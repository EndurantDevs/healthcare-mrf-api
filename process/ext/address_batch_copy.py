# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Append-only streaming COPY population for distinct native address stages."""

from __future__ import annotations

import asyncio
import io
import logging
import re
from contextlib import suppress
from typing import Any
from uuid import uuid4

from process.ext import address_batch
from process.provider_directory_projection_stage import _copy_driver
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_ADDRESS_FIELDS = ("first_line", "second_line", "city_name", "state_name", "postal_code", "country_code")
_STAGE_COLUMNS = ("row_id", *_ADDRESS_FIELDS, "lookup_key", "native_fields")
_QUOTED_RELATION_RE = re.compile(r'^"([^"]+)"\."([^"]+)"$')
_COPY_TEXT_ESCAPE = str.maketrans({"\\": "\\\\", "\t": "\\t", "\n": "\\n", "\r": "\\r"})


def parse_quoted_relation(table: str) -> tuple[str, str] | None:
    """Split a double-quoted schema.table relation string into unquoted parts."""
    matched = _QUOTED_RELATION_RE.fullmatch(table.strip())
    if matched is None:
        return None
    return matched.group(1), matched.group(2)


def _copy_cell(value: str | None) -> str:
    if value is None:
        return "\\N"
    return value.translate(_COPY_TEXT_ESCAPE)


def _utf8_len(text_value: str | None) -> int:
    if text_value is None:
        return 0
    return len(text_value) if text_value.isascii() else len(text_value.encode("utf-8"))


def _flush_sub_batch(
    encoded_fields: list[str | None],
    sub_indices: list[int],
    sub_tuples: list[tuple[str | None, ...]],
) -> None:
    if not sub_tuples:
        return
    prepared_json = address_batch.prepare_address_batch_json(sub_tuples, is_deduplicated=True)
    if prepared_json is not None:
        for idx, payload in zip(sub_indices, prepared_json, strict=True):
            encoded_fields[idx] = payload
    sub_indices.clear()
    sub_tuples.clear()


def _prepare_batch_sync(
    batch_rows: list[tuple[Any, ...]],
    start_row_id: int,
) -> bytes:
    """Canonicalize bounded sub-batches in Rust and encode one PostgreSQL text COPY payload."""
    encoded_fields: list[str | None] = [None] * len(batch_rows)
    sub_indices: list[int] = []
    sub_tuples: list[tuple[str | None, ...]] = []
    sub_bytes = 0
    for idx, row in enumerate(batch_rows):
        tuple_vals = (row[0], row[1], row[2], row[3], row[4], row[5])
        lengths = [_utf8_len(val) for val in tuple_vals]
        if any(length > address_batch.MAX_FIELD_BYTES for length in lengths):
            continue
        row_bytes = sum(lengths)
        if sub_tuples and (
            len(sub_tuples) >= address_batch.MAX_ROWS or sub_bytes + row_bytes > address_batch.MAX_INPUT_BYTES
        ):
            _flush_sub_batch(encoded_fields, sub_indices, sub_tuples)
            sub_bytes = 0
        sub_indices.append(idx)
        sub_tuples.append(tuple_vals)
        sub_bytes += row_bytes
    _flush_sub_batch(encoded_fields, sub_indices, sub_tuples)
    lines = [
        f"{start_row_id + offset}\t{_copy_cell(row[0])}\t{_copy_cell(row[1])}\t{_copy_cell(row[2])}\t"
        f"{_copy_cell(row[3])}\t{_copy_cell(row[4])}\t{_copy_cell(row[5])}\t"
        f"{_copy_cell(row[6])}\t{_copy_cell(native_json)}\n"
        for offset, (row, native_json) in enumerate(zip(batch_rows, encoded_fields, strict=True))
    ]
    return "".join(lines).encode("utf-8")


async def _encode_batch(batch_rows: list[tuple[Any, ...]], start_row_id: int) -> bytes:
    return await drain_operation(
        asyncio.to_thread(_prepare_batch_sync, batch_rows, start_row_id),
        preserve_cancellation=True,
    )


async def _resolve_transaction_driver(database: Any) -> Any | None:
    binding_fn = getattr(database, "_transaction_binding", None)
    if not callable(binding_fn):
        return None
    binding = binding_fn()
    if binding is None or getattr(binding, "session", None) is None:
        return None
    try:
        driver = await _copy_driver(binding.session)
    except Exception as exc:
        logger.debug("Falling back from direct COPY driver on address batch stage: %s", exc)
        return None
    if not (
        callable(getattr(driver, "execute", None))
        and callable(getattr(driver, "fetch", None))
        and callable(getattr(driver, "copy_to_table", None))
    ):
        return None
    return driver


async def _flush_copy_payload(driver: Any, schema_name: str, rel_name: str, copy_payload: bytes) -> None:
    if not copy_payload:
        return
    await driver.copy_to_table(
        rel_name,
        schema_name=schema_name,
        columns=_STAGE_COLUMNS,
        source=io.BytesIO(copy_payload),
        format="text",
    )


async def _stream_cursor_to_copy(
    driver: Any,
    cursor_name: str,
    schema_name: str,
    rel_name: str,
    cancel_check: Any,
) -> None:
    pending_task: asyncio.Task[bytes] | None = None
    next_row_id = 1
    try:
        while True:
            if cancel_check is not None:
                await cancel_check()
            fetched_rows = await driver.fetch(f"FETCH {address_batch.MAX_ROWS} FROM {cursor_name}")
            if not fetched_rows:
                break
            batch_rows = [tuple(row_record) for row_record in fetched_rows]
            next_task = asyncio.create_task(_encode_batch(batch_rows, next_row_id))
            next_row_id += len(batch_rows)
            if pending_task is not None:
                await _flush_copy_payload(driver, schema_name, rel_name, await pending_task)
            pending_task = next_task
        if pending_task is not None:
            copy_payload = await pending_task
            pending_task = None
            await _flush_copy_payload(driver, schema_name, rel_name, copy_payload)
    finally:
        if pending_task is not None and not pending_task.done():
            pending_task.cancel()
            await drain_operation(asyncio.gather(pending_task, return_exceptions=True), preserve_cancellation=True)


async def has_populated_stage_streaming(
    database: Any,
    table: str,
    source_sql: str,
    parameters: dict[str, Any],
    cancel_check: Any,
    *,
    lookup_key_expr: str,
) -> bool:
    """Stream distinct inputs through Rust canonicalization and append-only COPY with zero UPDATEs."""
    if parameters or address_batch.prepare_address_batch is not address_batch._DEFAULT_PREPARE_ADDRESS_BATCH:
        return False
    parsed_relation = parse_quoted_relation(table)
    if parsed_relation is None:
        return False
    driver = await _resolve_transaction_driver(database)
    if driver is None:
        return False
    schema_name, rel_name = parsed_relation
    cursor_name = f"addr_batch_cur_{uuid4().hex[:12]}"
    selected = ",".join(f'(source.{field})::text COLLATE "C" AS {field}' for field in _ADDRESS_FIELDS)
    columns = ",".join(_ADDRESS_FIELDS)
    await driver.execute(
        f"DECLARE {cursor_name} NO SCROLL CURSOR FOR "
        f"SELECT {columns}, {lookup_key_expr} AS lookup_key "
        f"FROM (SELECT DISTINCT {selected} FROM ({source_sql}) source) inputs"
    )
    try:
        await _stream_cursor_to_copy(driver, cursor_name, schema_name, rel_name, cancel_check)
    finally:
        if getattr(driver, "is_in_transaction", lambda: False)():
            with suppress(Exception):
                await driver.execute(f"CLOSE {cursor_name}")
    return True

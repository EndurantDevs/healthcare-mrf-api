# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Rust-accelerated archive coverage, dedup materialization, and display formatting."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from sqlalchemy import text

from process.ext import address_batch, address_batch_stage

DEDUP_TEMP_TABLE = "address_archive_resolve_dedup"
FORMATTED_TEMP_TABLE = "address_archive_resolve_formatted"
FORMAT_INPUTS_TEMP_TABLE = "address_archive_resolve_format_inputs"


def coverage_from_keyed_sql(*, staging: str, keyed_table: str) -> str:
    """Compute archive resolution coverage counts directly from pre-alias keyed rows."""
    return f"""
        SELECT jsonb_build_object(
            'eligible_key_rows',
                (SELECT count(*) FROM {staging} WHERE address_key IS NOT NULL)
                + (
                    SELECT count(*)
                      FROM {keyed_table}
                     WHERE staged_address_key IS NULL
                       AND line1_norm IS NOT NULL
                       AND state_code IS NOT NULL
                       AND zip5 IS NOT NULL
                       AND country_code = 'US'
                ),
            'eligible_null_key_rows',
                (
                    SELECT count(*)
                      FROM {keyed_table}
                     WHERE staged_address_key IS NULL
                       AND line1_norm IS NOT NULL
                       AND state_code IS NOT NULL
                       AND zip5 IS NOT NULL
                       AND country_code = 'US'
                )
        );
    """


async def materialize_dedup_table(session: Any, dedup_cte: str) -> str:
    """Materialize deduplicated keyed rows once per archive resolve transaction."""
    await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{DEDUP_TEMP_TABLE};"))
    await session.execute(text(f"CREATE TEMP TABLE {DEDUP_TEMP_TABLE} ON COMMIT DROP AS {dedup_cte};"))
    await session.execute(text(f"CREATE UNIQUE INDEX ON {DEDUP_TEMP_TABLE} (address_key);"))
    await session.execute(text(f"ANALYZE {DEDUP_TEMP_TABLE};"))
    return DEDUP_TEMP_TABLE


async def _has_supported_ascii_case(session: Any, input_table: str) -> bool:
    probes = []
    for field_name in address_batch_stage.ADDRESS_FIELDS:
        prefix = f"left(COALESCE((probe_input.{field_name})::text,''),0)"
        for operation, sample_text, expected_text in (
            ("lower", "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"),
            ("upper", "abcdefghijklmnopqrstuvwxyz", "ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
        ):
            probes.append(
                f"convert_to({operation}({prefix}||'{sample_text}'),'UTF8')=convert_to('{expected_text}','UTF8')"
            )
    probe_result = await session.execute(text(f"SELECT {','.join(probes)} FROM {input_table} AS probe_input LIMIT 1"))
    probe_rows = probe_result.all()
    return not probe_rows or all(flag is True for flag in probe_rows[0])


def format_bounded_address_tuples(
    address_tuples: Sequence[tuple[str | None, str | None, str | None, str | None, str | None, str | None]],
) -> list[tuple[bool, str | None]] | None:
    """Format tuples via Rust in bounded chunks, marking oversized entries for SQL fallback."""
    outcomes: list[tuple[bool, str | None]] = [(False, None)] * len(address_tuples)
    cursor = 0
    while cursor < len(address_tuples):
        eligible_indices: list[int] = []
        eligible_tuples: list[tuple[str | None, str | None, str | None, str | None, str | None, str | None]] = []
        total_bytes = 0
        while cursor < len(address_tuples):
            addr_tuple = address_tuples[cursor]
            field_lengths = [
                address_batch._utf8_byte_length(field_text) for field_text in addr_tuple if field_text is not None
            ]
            if any(length > address_batch.MAX_FIELD_BYTES for length in field_lengths):
                cursor += 1
                continue
            tuple_bytes = sum(field_lengths)
            if eligible_tuples and (
                len(eligible_tuples) == address_batch.MAX_ROWS
                or total_bytes + tuple_bytes > address_batch.MAX_INPUT_BYTES
            ):
                break
            if tuple_bytes > address_batch.MAX_INPUT_BYTES:
                cursor += 1
                continue
            total_bytes += tuple_bytes
            eligible_indices.append(cursor)
            eligible_tuples.append(addr_tuple)
            cursor += 1
        if not eligible_tuples:
            continue
        formatted_outcomes = address_batch.format_address_batch(eligible_tuples)
        if formatted_outcomes is None:
            return None
        for idx, outcome in zip(eligible_indices, formatted_outcomes, strict=True):
            outcomes[idx] = outcome
    return outcomes


async def _copy_driver(session: Any) -> Any | None:
    connection = await session.connection()
    raw_connection = await connection.get_raw_connection()
    driver_connection = getattr(raw_connection, "driver_connection", raw_connection)
    if callable(getattr(driver_connection, "copy_records_to_table", None)):
        return driver_connection
    return None


async def _write_formatted_batch(
    session: Any,
    driver: Any | None,
    accepted_entries: list[tuple[Any, str, str | None]],
) -> None:
    if not accepted_entries:
        return
    if driver is not None:
        await driver.copy_records_to_table(
            FORMATTED_TEMP_TABLE,
            schema_name="pg_temp",
            columns=("address_key", "input_key", "is_accepted", "formatted_address"),
            records=[(addr_key, input_key, True, label) for addr_key, input_key, label in accepted_entries],
        )
        return
    await session.execute(
        text(
            f"INSERT INTO {FORMATTED_TEMP_TABLE} (address_key, input_key, is_accepted, formatted_address) "
            "SELECT addr_key, input_key, true, label FROM unnest("
            "CAST(:addr_keys AS uuid[]), CAST(:input_keys AS text[]), CAST(:labels AS text[])"
            ") AS prepared(addr_key, input_key, label);"
        ),
        {
            "addr_keys": [entry[0] for entry in accepted_entries],
            "input_keys": [entry[1] for entry in accepted_entries],
            "labels": [entry[2] for entry in accepted_entries],
        },
    )


async def _stage_format_inputs_table(
    session: Any,
    *,
    archive: str,
    dedup_table: str,
    source_bit: int,
    priority: int,
) -> None:
    await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{FORMAT_INPUTS_TEMP_TABLE};"))
    await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{FORMATTED_TEMP_TABLE};"))
    input_key_expr = address_batch_stage.lookup_key_sql(
        [f"staged.{field_name}" for field_name in address_batch_stage.ADDRESS_FIELDS]
    )
    await session.execute(
        text(f"""
            CREATE TEMP TABLE {FORMAT_INPUTS_TEMP_TABLE} ON COMMIT DROP AS
            SELECT
                row_number() OVER () AS row_id,
                staged.address_key,
                staged.first_line,
                staged.second_line,
                staged.city_name,
                staged.state_name,
                staged.postal_code,
                staged.country_code,
                {input_key_expr} AS input_key
              FROM (
                SELECT
                    d.address_key,
                    d.first_line,
                    d.second_line,
                    d.city_name,
                    d.state_name,
                    d.postal_code,
                    d.country_code
                  FROM {dedup_table} AS d
                 WHERE NOT EXISTS (
                       SELECT 1 FROM {archive} AS existing WHERE existing.address_key = d.address_key
                 )
                UNION ALL
                SELECT
                    c.address_key,
                    CASE WHEN :priority < c.display_priority THEN d.first_line ELSE c.first_line END AS first_line,
                    CASE WHEN :priority < c.display_priority THEN d.second_line ELSE c.second_line END AS second_line,
                    CASE WHEN :priority < c.display_priority THEN d.city_name ELSE c.city_name END AS city_name,
                    CASE WHEN :priority < c.display_priority THEN d.state_name ELSE c.state_name END AS state_name,
                    CASE WHEN :priority < c.display_priority THEN d.postal_code ELSE c.postal_code END AS postal_code,
                    c.country_code
                  FROM {archive} AS c
                  JOIN {dedup_table} AS d
                    ON d.address_key = c.address_key
                 WHERE c.source_bits & :source_bit = 0
                    OR :priority < c.display_priority
              ) AS staged;
        """),
        {"source_bit": source_bit, "priority": priority},
    )


def _page_end(headers: Sequence[tuple[int, int, bool]]) -> int | None:
    """Return the last contiguous row_id fitting within the per-page byte budget."""
    total_bytes = 0
    last_row_id: int | None = None
    for row_id, row_bytes, is_bounded in headers:
        if not is_bounded or total_bytes + row_bytes > address_batch.MAX_INPUT_BYTES:
            break
        total_bytes += row_bytes
        last_row_id = row_id
    return last_row_id


async def _has_filled_formatted_table(
    session: Any,
    *,
    cancel_check: Callable[[], Awaitable[None]] | None,
) -> bool:
    driver = await _copy_driver(session)
    lengths = [f"COALESCE(octet_length({field_name}), 0)::bigint" for field_name in address_batch_stage.ADDRESS_FIELDS]
    header_query = text(
        f"SELECT row_id, {' + '.join(lengths)}, GREATEST({', '.join(lengths)}) <= :field_limit "
        f"FROM {FORMAT_INPUTS_TEMP_TABLE} "
        "WHERE row_id > :after_id ORDER BY row_id LIMIT :batch_size;"
    )
    page_query = text(
        "SELECT address_key, input_key, first_line, second_line, city_name, state_name, postal_code, country_code "
        f"FROM {FORMAT_INPUTS_TEMP_TABLE} "
        "WHERE row_id > :start_id AND row_id <= :end_id ORDER BY row_id;"
    )
    after_id = 0
    while True:
        if cancel_check is not None:
            await cancel_check()
        header_result = await session.execute(
            header_query,
            {
                "after_id": after_id,
                "batch_size": address_batch.MAX_ROWS,
                "field_limit": address_batch.MAX_FIELD_BYTES,
            },
        )
        headers = header_result.all()
        if not headers:
            return True
        end_id = _page_end(headers)
        if end_id is None:
            after_id = headers[0][0]
            continue
        chunk_result = await session.execute(page_query, {"start_id": after_id, "end_id": end_id})
        input_entries = chunk_result.all()
        outcomes = await asyncio.to_thread(
            format_bounded_address_tuples,
            [tuple(entry[2:]) for entry in input_entries],
        )
        if outcomes is None:
            return False
        accepted_entries = [
            (entry[0], entry[1], label)
            for entry, (is_accepted, label) in zip(input_entries, outcomes, strict=True)
            if is_accepted
        ]
        await _write_formatted_batch(session, driver, accepted_entries)
        after_id = end_id


async def prepare_formatted_archive_table(
    session: Any,
    *,
    archive: str,
    dedup_table: str,
    source_bit: int,
    priority: int,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
) -> str | None:
    """Pre-render archive INSERT and UPDATE display labels in Rust into a temp lookup table."""
    if not address_batch.is_native_available():
        return None
    await _stage_format_inputs_table(
        session,
        archive=archive,
        dedup_table=dedup_table,
        source_bit=source_bit,
        priority=priority,
    )
    if not await _has_supported_ascii_case(session, FORMAT_INPUTS_TEMP_TABLE):
        await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{FORMAT_INPUTS_TEMP_TABLE};"))
        return None
    await session.execute(text(f"CREATE UNIQUE INDEX ON {FORMAT_INPUTS_TEMP_TABLE} (row_id);"))
    await session.execute(
        text(
            f"CREATE TEMP TABLE {FORMATTED_TEMP_TABLE} ("
            "address_key uuid NOT NULL, input_key text NOT NULL, is_accepted boolean NOT NULL, formatted_address text"
            ") ON COMMIT DROP;"
        )
    )
    is_native_complete = await _has_filled_formatted_table(session, cancel_check=cancel_check)
    await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{FORMAT_INPUTS_TEMP_TABLE};"))
    if not is_native_complete:
        await session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{FORMATTED_TEMP_TABLE};"))
        return None
    await session.execute(text(f"CREATE UNIQUE INDEX ON {FORMATTED_TEMP_TABLE} (address_key);"))
    await session.execute(text(f"ANALYZE {FORMATTED_TEMP_TABLE};"))
    return FORMATTED_TEMP_TABLE


def insert_archive_formatted_expr(formatted_table: str | None, formatted_renderer: str) -> tuple[str, str]:
    """Return optional LEFT JOIN and formatted_address expression for archive INSERT."""
    selected_fields = [f"d.{field_name}" for field_name in address_batch_stage.ADDRESS_FIELDS]
    fallback_expr = f"{formatted_renderer}({', '.join(selected_fields)})"
    if formatted_table is None:
        return "", fallback_expr
    selected_key = address_batch_stage.lookup_key_sql(selected_fields)
    join_clause = f"LEFT JOIN {formatted_table} AS fmt ON fmt.address_key = d.address_key"
    return (
        join_clause,
        f"CASE WHEN fmt.is_accepted IS TRUE AND fmt.input_key = {selected_key} "
        f"THEN fmt.formatted_address ELSE {fallback_expr} END",
    )


def update_archive_formatted_expr(formatted_table: str | None, formatted_renderer: str) -> tuple[str, str]:
    """Return optional LEFT JOIN and formatted_address expression for archive UPDATE."""
    selected_fields = [
        "CASE WHEN :priority < c.display_priority THEN d.first_line ELSE c.first_line END",
        "CASE WHEN :priority < c.display_priority THEN d.second_line ELSE c.second_line END",
        "CASE WHEN :priority < c.display_priority THEN d.city_name ELSE c.city_name END",
        "CASE WHEN :priority < c.display_priority THEN d.state_name ELSE c.state_name END",
        "CASE WHEN :priority < c.display_priority THEN d.postal_code ELSE c.postal_code END",
        "c.country_code",
    ]
    fallback_expr = f"{formatted_renderer}({', '.join(selected_fields)})"
    if formatted_table is None:
        return "", fallback_expr
    selected_key = address_batch_stage.lookup_key_sql(selected_fields)
    join_clause = f"LEFT JOIN {formatted_table} AS fmt ON fmt.address_key = d.address_key"
    return (
        join_clause,
        f"CASE WHEN fmt.is_accepted IS TRUE AND fmt.input_key = {selected_key} "
        f"THEN fmt.formatted_address ELSE {fallback_expr} END",
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive bounded V4 dictionary stage validation, publication, and cleanup."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_snapshot_candidates import copy_snapshot_candidate
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_ESTIMATED_ROW_BYTES,
    _V4_DICTIONARY_HEARTBEAT_SECONDS,
    _V4DenseDictionaryStage,
    _V4DictionaryBatchSizer,
)


def _v4_dictionary_ranges(
    expected_count: int,
    *,
    estimated_row_bytes: int = _V4_DICTIONARY_ESTIMATED_ROW_BYTES,
) -> Iterable[tuple[int, int]]:
    """Yield default byte-bounded ranges for deterministic planning and tests."""
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    sizer = sizer_cls(estimated_row_bytes=estimated_row_bytes)
    normalized_count = int(expected_count)
    for range_start in range(0, normalized_count, sizer.current_rows):
        yield (range_start, min(range_start + sizer.current_rows, normalized_count))


def _validated_dense_dictionary_range_sum(
    range_summary: Sequence[Any],
    *,
    range_start: int,
    range_end: int,
) -> int:
    """Validate one dense dictionary range and return its observed sum."""
    expected_rows = range_end - range_start
    if (
        int(range_summary[0]) != expected_rows
        or range_summary[1] != range_start
        or range_summary[2] != range_end - 1
        or not bool(range_summary[3])
    ):
        raise RuntimeError("PTG V4 dictionary COPY changed or duplicated keys")
    return int(range_summary[4])


async def _await_v4_dictionary_statement(
    statement_awaitable: Awaitable[Any],
    *,
    heartbeat_callback: Callable[[], None] | None,
    heartbeat_seconds: float = _V4_DICTIONARY_HEARTBEAT_SECONDS,
) -> tuple[Any, float]:
    """Await one statement while repeating only already-completed progress."""
    normalized_heartbeat = float(heartbeat_seconds)
    if normalized_heartbeat <= 0:
        raise ValueError("PTG V4 dictionary heartbeat must be positive")
    active_time = publish_override("time", time)
    active_asyncio = publish_override("asyncio", asyncio)
    started_at = active_time.monotonic()
    statement_task = active_asyncio.ensure_future(statement_awaitable)
    try:
        while True:
            try:
                statement_result = await active_asyncio.wait_for(
                    active_asyncio.shield(statement_task),
                    timeout=normalized_heartbeat,
                )
                return statement_result, active_time.monotonic() - started_at
            except TimeoutError:
                if statement_task.done():
                    return statement_task.result(), active_time.monotonic() - started_at
                if heartbeat_callback is not None:
                    heartbeat_callback()
    except BaseException:
        if not statement_task.done():
            statement_task.cancel()
        with suppress(BaseException):
            await statement_task
        raise


async def _has_out_of_range_dictionary_key(
    session: Any,
    *,
    schema: str,
    stage_table: str,
    key_name: str,
    expected_count: int,
    heartbeat_callback: Callable[[], None] | None,
) -> bool:
    """Probe indexed lower and upper dense-key boundaries."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    parameters_by_name = {"expected_count": int(expected_count)}
    for predicate, ordering in (
        (f"{key_name} < 0", f"{key_name} DESC"),
        (f"{key_name} >= :expected_count", key_name),
    ):
        invalid_key, _elapsed_seconds = await await_statement(
            session.scalar(
                active_db.text(
                    f"""
                    SELECT {key_name}
                      FROM {schema}.{stage_table}
                     WHERE {predicate}
                     ORDER BY {ordering}
                     LIMIT 1
                    """
                ),
                parameters_by_name,
            ),
            heartbeat_callback=heartbeat_callback,
        )
        if invalid_key is not None:
            return True
    return False


def _v4_dictionary_range_end(
    *,
    range_start: int,
    expected_count: int,
    sizer: _V4DictionaryBatchSizer,
) -> int:
    """Return the next exclusive boundary under the current adaptive size."""
    return min(int(range_start) + int(sizer.current_rows), int(expected_count))


async def _validate_v4_dictionary_stage(
    session: Any,
    *,
    schema: str,
    stage: _V4DenseDictionaryStage,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Validate dense stage keys and values in real bounded ranges."""
    if not stage.dense_keys:
        validate_sparse = publish_override(
            "_validate_v4_sparse_dictionary_stage",
            _validate_v4_sparse_dictionary_stage,
        )
        await validate_sparse(
            session,
            schema=schema,
            stage=stage,
            progress_callback=progress_callback,
            heartbeat_callback=heartbeat_callback,
        )
        return
    stage_table = _quote_ident(stage.stage_table)
    key_name = _quote_ident(stage.key_name)
    validated_dense_sum = publish_override(
        "_validated_v4_dense_dictionary_sum",
        _validated_v4_dense_dictionary_sum,
    )
    has_out_of_range = publish_override(
        "_has_out_of_range_dictionary_key",
        _has_out_of_range_dictionary_key,
    )
    observed_sum = await validated_dense_sum(
        session,
        schema=schema,
        stage=stage,
        stage_table=stage_table,
        key_name=key_name,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
    )
    has_out_of_range_key = await has_out_of_range(
        session,
        schema=schema,
        stage_table=stage_table,
        key_name=key_name,
        expected_count=stage.expected_count,
        heartbeat_callback=heartbeat_callback,
    )
    if bool(has_out_of_range_key) or (stage.expected_sum is not None and observed_sum != int(stage.expected_sum)):
        raise RuntimeError("PTG V4 dictionary COPY changed or duplicated keys")


async def _validated_v4_dense_dictionary_sum(
    session: Any,
    *,
    schema: str,
    stage: _V4DenseDictionaryStage,
    stage_table: str,
    key_name: str,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None,
) -> int:
    """Validate bounded dense ranges and return their observed value sum."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    range_end_fn = publish_override("_v4_dictionary_range_end", _v4_dictionary_range_end)
    validate_range_sum = publish_override(
        "_validated_dense_dictionary_range_sum",
        _validated_dense_dictionary_range_sum,
    )
    observed_sum = 0
    range_start = 0
    sizer = sizer_cls(estimated_row_bytes=stage.estimated_row_bytes)
    while range_start < int(stage.expected_count):
        range_end = range_end_fn(
            range_start=range_start,
            expected_count=stage.expected_count,
            sizer=sizer,
        )
        range_summary_result, elapsed_seconds = await await_statement(
            session.execute(
                active_db.text(
                    f"""
                        SELECT COUNT(*)::bigint, MIN({key_name}), MAX({key_name}),
                               COALESCE(BOOL_AND({stage.value_predicate}), TRUE),
                               COALESCE(SUM({stage.sum_expression}), 0)::bigint
                          FROM {schema}.{stage_table}
                         WHERE {key_name} >= :range_start
                           AND {key_name} < :range_end
                        """
                ),
                {"range_start": range_start, "range_end": range_end},
            ),
            heartbeat_callback=heartbeat_callback,
        )
        range_summary = range_summary_result.one()
        expected_rows = range_end - range_start
        observed_sum += validate_range_sum(
            range_summary,
            range_start=range_start,
            range_end=range_end,
        )
        if progress_callback is not None:
            progress_callback("validated_dictionary_rows", expected_rows)
            progress_callback("publish_batches", 1)
        sizer.observe(elapsed_seconds)
        range_start = range_end
    return observed_sum


async def _v4_sparse_dictionary_summary(
    session: Any,
    *,
    schema: str,
    stage_table: str,
    key_name: str,
    stage: _V4DenseDictionaryStage,
    previous_key: int,
    batch_rows: int,
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[Any, float]:
    """Read one ordered sparse validation summary under the adaptive limit."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    return await await_statement(
        session.execute(
            active_db.text(
                f"""
                WITH batch AS MATERIALIZED (
                    SELECT *
                      FROM {schema}.{stage_table}
                     WHERE {key_name} > :previous_key
                     ORDER BY {key_name}
                     LIMIT :batch_rows
                )
                SELECT COUNT(*)::bigint, MIN({key_name}), MAX({key_name}),
                       COALESCE(BOOL_AND({stage.value_predicate}), TRUE),
                       COALESCE(SUM({stage.sum_expression}), 0)::bigint
                  FROM batch
                """
            ),
            {
                "previous_key": previous_key,
                "batch_rows": int(batch_rows),
            },
        ),
        heartbeat_callback=heartbeat_callback,
    )


async def _validate_v4_sparse_dictionary_stage(
    session: Any,
    *,
    schema: str,
    stage: _V4DenseDictionaryStage,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Validate one sparse-key dictionary through ordered physical batches."""
    sparse_summary_loader = publish_override(
        "_v4_sparse_dictionary_summary",
        _v4_sparse_dictionary_summary,
    )
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    stage_table = _quote_ident(stage.stage_table)
    key_name = _quote_ident(stage.key_name)
    previous_key = -1
    observed_count = 0
    observed_sum = 0
    sizer = sizer_cls(estimated_row_bytes=stage.estimated_row_bytes)
    while True:
        batch_result, elapsed_seconds = await sparse_summary_loader(
            session,
            schema=schema,
            stage_table=stage_table,
            key_name=key_name,
            stage=stage,
            previous_key=previous_key,
            batch_rows=sizer.current_rows,
            heartbeat_callback=heartbeat_callback,
        )
        batch_summary = batch_result.one()
        batch_count = int(batch_summary[0])
        if batch_count == 0:
            break
        first_key = int(batch_summary[1])
        last_key = int(batch_summary[2])
        if first_key <= previous_key or not bool(batch_summary[3]):
            raise RuntimeError("PTG V4 dictionary COPY changed or duplicated keys")
        observed_count += batch_count
        observed_sum += int(batch_summary[4])
        previous_key = last_key
        if progress_callback is not None:
            progress_callback("validated_dictionary_rows", batch_count)
            progress_callback("publish_batches", 1)
        sizer.observe(elapsed_seconds)
    if observed_count != int(stage.expected_count) or (
        stage.expected_sum is not None and observed_sum != int(stage.expected_sum)
    ):
        raise RuntimeError("PTG V4 dictionary COPY changed or duplicated keys")


def _v4_dictionary_range_contract(
    schema: str,
    stage: _V4DenseDictionaryStage,
) -> tuple[str, str, tuple[Any, Any]]:
    """Quote one dense stage and build its reusable range statements."""
    active_db = publish_override("db", db)
    stage_table = _quote_ident(stage.stage_table)
    target_table = _quote_ident(stage.target_table)
    key_name = _quote_ident(stage.key_name)
    quoted_columns = tuple(_quote_ident(column) for column in stage.columns)
    columns = ", ".join(quoted_columns)
    matching_columns = " AND ".join(f"stored.{column} = staged.{column}" for column in quoted_columns)
    statements = (
        active_db.text(
            f"""
            INSERT INTO {schema}.{target_table} (snapshot_key, {columns})
            SELECT :snapshot_key, {columns}
              FROM {schema}.{stage_table}
             WHERE {key_name} >= :range_start
               AND {key_name} < :range_end
             ORDER BY {key_name}
            ON CONFLICT DO NOTHING
            """
        ),
        active_db.text(
            f"""
            SELECT COUNT(*)::bigint
              FROM {schema}.{stage_table} AS staged
              JOIN {schema}.{target_table} AS stored
                ON stored.snapshot_key = :snapshot_key
               AND {matching_columns}
             WHERE staged.{key_name} >= :range_start
               AND staged.{key_name} < :range_end
            """
        ),
    )
    return target_table, key_name, statements


async def _publish_v4_dictionary_range(
    session: Any,
    *,
    statements: tuple[Any, Any],
    parameters_by_name: Mapping[str, int],
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[int, float]:
    """Publish and verify one authenticated dense dictionary range."""
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    insert_statement, verification_statement = statements
    _, insert_seconds = await await_statement(
        session.execute(insert_statement, parameters_by_name),
        heartbeat_callback=heartbeat_callback,
    )
    matching_count, verification_seconds = await await_statement(
        session.scalar(verification_statement, parameters_by_name),
        heartbeat_callback=heartbeat_callback,
    )
    return int(matching_count or 0), max(insert_seconds, verification_seconds)


async def _publish_v4_dictionary_stage_ranges(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    stage: _V4DenseDictionaryStage,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
    build_token: str | None = None,
) -> None:
    """Attach guarded dictionaries only after complete candidate validation."""
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    copy_candidate = publish_override("copy_snapshot_candidate", copy_snapshot_candidate)
    if stage.target_table != "ptg2_v3_provider_group":
        if not build_token:
            raise RuntimeError("PTG dictionary candidate requires its build token")
        await await_statement(
            copy_candidate(
                session,
                schema_name=schema[1:-1].replace('""', '"'),
                table=stage.target_table,
                snapshot_key=snapshot_key,
                build_token=build_token,
                stage_table=stage.stage_table,
                columns=stage.columns,
                expected_count=stage.expected_count,
            ),
            heartbeat_callback=heartbeat_callback,
        )
        if progress_callback is not None:
            progress_callback("published_dictionary_rows", stage.expected_count)
        return
    if stage.dense_keys:
        publish_dense = publish_override(
            "_publish_v4_dense_dictionary_ranges",
            _publish_v4_dense_dictionary_ranges,
        )
        await publish_dense(
            session,
            schema=schema,
            snapshot_key=snapshot_key,
            stage=stage,
            progress_callback=progress_callback,
            heartbeat_callback=heartbeat_callback,
        )
    else:
        publish_sparse = publish_override(
            "_publish_v4_sparse_dictionary_stage_ranges",
            _publish_v4_sparse_ranges,
        )
        await publish_sparse(
            session,
            schema=schema,
            snapshot_key=snapshot_key,
            stage=stage,
            progress_callback=progress_callback,
            heartbeat_callback=heartbeat_callback,
        )


async def _publish_v4_dense_dictionary_ranges(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    stage: _V4DenseDictionaryStage,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Publish one dense dictionary through bounded key-range statements."""
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    range_contract_fn = publish_override("_v4_dictionary_range_contract", _v4_dictionary_range_contract)
    range_end_fn = publish_override("_v4_dictionary_range_end", _v4_dictionary_range_end)
    publish_range = publish_override("_publish_v4_dictionary_range", _publish_v4_dictionary_range)
    reject_extra = publish_override("_reject_v4_dictionary_extra_keys", _reject_v4_dictionary_extra_keys)
    target_table, key_name, statements = range_contract_fn(schema, stage)
    range_start = 0
    sizer = sizer_cls(estimated_row_bytes=stage.estimated_row_bytes)
    while range_start < int(stage.expected_count):
        range_end = range_end_fn(
            range_start=range_start,
            expected_count=stage.expected_count,
            sizer=sizer,
        )
        range_parameters_by_name = {
            "snapshot_key": int(snapshot_key),
            "range_start": range_start,
            "range_end": range_end,
        }
        matching_count, elapsed_seconds = await publish_range(
            session,
            statements=statements,
            parameters_by_name=range_parameters_by_name,
            heartbeat_callback=heartbeat_callback,
        )
        expected_rows = range_end - range_start
        if matching_count != expected_rows:
            raise RuntimeError("PTG V4 persisted dictionary rows changed")
        if progress_callback is not None:
            progress_callback("published_dictionary_rows", expected_rows)
            progress_callback("publish_batches", 1)
        sizer.observe(elapsed_seconds)
        range_start = range_end
    await reject_extra(
        session,
        schema=schema,
        target_table=target_table,
        key_name=key_name,
        snapshot_key=int(snapshot_key),
        expected_count=int(stage.expected_count),
        heartbeat_callback=heartbeat_callback,
    )


async def _reject_v4_dictionary_extra_keys(
    session: Any,
    *,
    schema: str,
    target_table: str,
    key_name: str,
    snapshot_key: int,
    expected_count: int,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Reject indexed target keys outside the authenticated dense span."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    parameters_by_name = {
        "snapshot_key": snapshot_key,
        "expected_count": expected_count,
    }
    for predicate, ordering in (
        (f"{key_name} < 0", f"{key_name} DESC"),
        (f"{key_name} >= :expected_count", key_name),
    ):
        invalid_key, _elapsed_seconds = await await_statement(
            session.scalar(
                active_db.text(
                    f"""
                    SELECT {key_name}
                      FROM {schema}.{target_table}
                     WHERE snapshot_key = :snapshot_key
                       AND {predicate}
                     ORDER BY {ordering}
                     LIMIT 1
                    """
                ),
                parameters_by_name,
            ),
            heartbeat_callback=heartbeat_callback,
        )
        if invalid_key is not None:
            raise RuntimeError("PTG V4 persisted dictionary rows changed")


async def _v4_sparse_batch_boundary(
    session: Any,
    *,
    schema: str,
    stage_table: str,
    key_name: str,
    previous_key: int,
    batch_rows: int,
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[int, int | None, float]:
    """Read one sparse batch count and inclusive upper key."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    batch_result, elapsed_seconds = await await_statement(
        session.execute(
            active_db.text(
                f"""
                SELECT COUNT(*)::bigint, MAX({key_name})
                  FROM (
                        SELECT {key_name}
                          FROM {schema}.{stage_table}
                         WHERE {key_name} > :previous_key
                         ORDER BY {key_name}
                         LIMIT :batch_rows
                       ) AS batch
                """
            ),
            {
                "previous_key": previous_key,
                "batch_rows": int(batch_rows),
            },
        ),
        heartbeat_callback=heartbeat_callback,
    )
    batch_count, raw_last_key = batch_result.one()
    return (
        int(batch_count),
        None if raw_last_key is None else int(raw_last_key),
        elapsed_seconds,
    )


async def _insert_v4_sparse_batch(
    session: Any,
    *,
    schema: str,
    stage_table: str,
    target_table: str,
    key_name: str,
    columns: str,
    parameters_by_name: Mapping[str, int],
    heartbeat_callback: Callable[[], None] | None,
) -> float:
    """Insert one exact sparse dictionary batch."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    _, insert_seconds = await await_statement(
        session.execute(
            active_db.text(
                f"""
                INSERT INTO {schema}.{target_table} (snapshot_key, {columns})
                SELECT :snapshot_key, {columns}
                  FROM {schema}.{stage_table}
                 WHERE {key_name} > :previous_key
                   AND {key_name} <= :last_key
                 ORDER BY {key_name}
                ON CONFLICT DO NOTHING
                """
            ),
            parameters_by_name,
        ),
        heartbeat_callback=heartbeat_callback,
    )
    return insert_seconds


async def _matching_v4_sparse_batch_count(
    session: Any,
    *,
    schema: str,
    stage_table: str,
    target_table: str,
    key_name: str,
    matching_columns: str,
    parameters_by_name: Mapping[str, int],
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[int, float]:
    """Count exact target rows for one sparse batch."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    matching_count, verification_seconds = await await_statement(
        session.scalar(
            active_db.text(
                f"""
                    SELECT COUNT(*)::bigint
                      FROM {schema}.{stage_table} AS staged
                      JOIN {schema}.{target_table} AS stored
                        ON stored.snapshot_key = :snapshot_key
                       AND {matching_columns}
                     WHERE staged.{key_name} > :previous_key
                       AND staged.{key_name} <= :last_key
                    """
            ),
            parameters_by_name,
        ),
        heartbeat_callback=heartbeat_callback,
    )
    return int(matching_count or 0), verification_seconds


async def _publish_v4_sparse_batch(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    stage: _V4DenseDictionaryStage,
    previous_key: int,
    last_key: int,
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[int, float]:
    """Insert and verify one exact sparse dictionary batch."""
    insert_batch = publish_override("_insert_v4_sparse_batch", _insert_v4_sparse_batch)
    matching_batch_count = publish_override(
        "_matching_v4_sparse_batch_count",
        _matching_v4_sparse_batch_count,
    )
    stage_table = _quote_ident(stage.stage_table)
    target_table = _quote_ident(stage.target_table)
    key_name = _quote_ident(stage.key_name)
    quoted_columns = tuple(_quote_ident(column) for column in stage.columns)
    parameters_by_name = {
        "snapshot_key": int(snapshot_key),
        "previous_key": previous_key,
        "last_key": last_key,
    }
    insert_seconds = await insert_batch(
        session,
        schema=schema,
        stage_table=stage_table,
        target_table=target_table,
        key_name=key_name,
        columns=", ".join(quoted_columns),
        parameters_by_name=parameters_by_name,
        heartbeat_callback=heartbeat_callback,
    )
    matching_count, verification_seconds = await matching_batch_count(
        session,
        schema=schema,
        stage_table=stage_table,
        target_table=target_table,
        key_name=key_name,
        matching_columns=" AND ".join(f"stored.{column} = staged.{column}" for column in quoted_columns),
        parameters_by_name=parameters_by_name,
        heartbeat_callback=heartbeat_callback,
    )
    return matching_count, max(insert_seconds, verification_seconds)


def _normalized_v4_target_key(raw_key: Any, previous_key: int | bytes) -> int | bytes:
    """Normalize one ordered target key without changing its key domain."""
    if isinstance(previous_key, bytes):
        return bytes(raw_key)
    return int(raw_key)


async def _count_v4_target_keys(
    session: Any,
    *,
    schema: str,
    target_table: str,
    key_name: str,
    snapshot_key: int,
    initial_key: int | bytes,
    estimated_row_bytes: int,
    heartbeat_callback: Callable[[], None] | None,
) -> int:
    """Enumerate persisted keys through adaptive indexed pages."""
    active_db = publish_override("db", db)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    normalize_key = publish_override("_normalized_v4_target_key", _normalized_v4_target_key)
    previous_key: Any = initial_key
    observed_count = 0
    sizer = sizer_cls(estimated_row_bytes=estimated_row_bytes)
    while True:
        key_result, elapsed_seconds = await await_statement(
            session.execute(
                active_db.text(
                    f"""
                    SELECT {key_name}
                      FROM {schema}.{target_table}
                     WHERE snapshot_key = :snapshot_key
                       AND {key_name} > :previous_key
                     ORDER BY {key_name}
                     LIMIT :batch_rows
                    """
                ),
                {
                    "snapshot_key": int(snapshot_key),
                    "previous_key": previous_key,
                    "batch_rows": int(sizer.current_rows),
                },
            ),
            heartbeat_callback=heartbeat_callback,
        )
        key_records = tuple(key_result.all())
        if not key_records:
            return observed_count
        for key_record in key_records:
            key: Any = normalize_key(key_record[0], previous_key)
            if key <= previous_key:
                raise RuntimeError("PTG V4 persisted dictionary rows changed")
            previous_key = key
        observed_count += len(key_records)
        sizer.observe(elapsed_seconds)


async def _validate_v4_sparse_target(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    target_table: str,
    key_name: str,
    stage: _V4DenseDictionaryStage,
    published_count: int,
    heartbeat_callback: Callable[[], None] | None,
) -> None:
    """Verify that sparse publication retained exactly the authenticated keys."""
    count_target_keys = publish_override("_count_v4_target_keys", _count_v4_target_keys)
    target_count = await count_target_keys(
        session,
        schema=schema,
        target_table=target_table,
        key_name=key_name,
        snapshot_key=int(snapshot_key),
        initial_key=-1,
        estimated_row_bytes=stage.estimated_row_bytes,
        heartbeat_callback=heartbeat_callback,
    )
    if published_count != int(stage.expected_count) or int(target_count or 0) != int(stage.expected_count):
        raise RuntimeError("PTG V4 persisted dictionary rows changed")


async def _publish_v4_sparse_ranges(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    stage: _V4DenseDictionaryStage,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Publish one sparse dictionary using ordered, bounded key batches."""
    sizer_cls = publish_override("_V4DictionaryBatchSizer", _V4DictionaryBatchSizer)
    boundary_reader = publish_override("_v4_sparse_batch_boundary", _v4_sparse_batch_boundary)
    publish_batch = publish_override("_publish_v4_sparse_batch", _publish_v4_sparse_batch)
    validate_target = publish_override("_validate_v4_sparse_target", _validate_v4_sparse_target)
    stage_table = _quote_ident(stage.stage_table)
    target_table = _quote_ident(stage.target_table)
    key_name = _quote_ident(stage.key_name)
    previous_key = -1
    published_count = 0
    sizer = sizer_cls(estimated_row_bytes=stage.estimated_row_bytes)
    while True:
        batch_count, last_key, boundary_seconds = await boundary_reader(
            session,
            schema=schema,
            stage_table=stage_table,
            key_name=key_name,
            previous_key=previous_key,
            batch_rows=sizer.current_rows,
            heartbeat_callback=heartbeat_callback,
        )
        if batch_count == 0 or last_key is None:
            break
        matching_count, publication_seconds = await publish_batch(
            session,
            schema=schema,
            snapshot_key=snapshot_key,
            stage=stage,
            previous_key=previous_key,
            last_key=last_key,
            heartbeat_callback=heartbeat_callback,
        )
        if int(matching_count or 0) != batch_count:
            raise RuntimeError("PTG V4 persisted dictionary rows changed")
        published_count += batch_count
        previous_key = last_key
        if progress_callback is not None:
            progress_callback("published_dictionary_rows", batch_count)
            progress_callback("publish_batches", 1)
        sizer.observe(max(boundary_seconds, publication_seconds))
    await validate_target(
        session,
        schema=schema,
        snapshot_key=snapshot_key,
        target_table=target_table,
        key_name=key_name,
        stage=stage,
        published_count=published_count,
        heartbeat_callback=heartbeat_callback,
    )


_publish_v4_sparse_dictionary_stage_ranges = _publish_v4_sparse_ranges


async def _drop_v4_dictionary_stages(
    schema: str,
    stages: Iterable[str],
) -> None:
    """Remove only this publication attempt's randomized unlogged stages."""
    active_db = publish_override("db", db)
    stage_names = tuple(stages)
    if not stage_names:
        return
    await active_db.status(
        "DROP TABLE IF EXISTS " + ", ".join(f"{schema}.{_quote_ident(stage)}" for stage in stage_names) + ";"
    )


async def _cleanup_v4_dictionary_attempt(
    *,
    schema: str,
    stages: Iterable[str],
    prepared_tax_identity_source: Any,
    preserve_primary_error: bool,
) -> None:
    """Drop publication stages and always release the ephemeral source COPY."""
    drop_stages = publish_override("_drop_v4_dictionary_stages", _drop_v4_dictionary_stages)
    try:
        await drop_stages(schema, stages)
    except BaseException:
        if not preserve_primary_error:
            raise
    finally:
        if prepared_tax_identity_source is not None:
            prepared_tax_identity_source.cleanup()

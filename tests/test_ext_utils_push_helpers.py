# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for decomposed push_objects helpers and timing utilities in process.ext.utils."""

from __future__ import annotations

import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from asyncpg.exceptions import UndefinedTableError
from sqlalchemy.exc import SQLAlchemyError

from process.ext import utils
from tests.ext_utils_import_coverage_support import (
    _Acquire,
    _CopyDriver,
    _fake_table,
    _InsertStatement,
)


def test_retryable_db_error_label_classifies_deadlocks_and_cycles():
    """Classify deadlock errors and avoid infinite loops on cyclic exception causes."""
    deadlock = SQLAlchemyError("deadlock detected while updating relation")
    assert utils._retryable_db_error_label(deadlock) == "deadlock"

    cyclic_outer = SQLAlchemyError("outer failure")
    cyclic_inner = RuntimeError("inner failure")
    cyclic_outer.__cause__ = cyclic_inner
    cyclic_inner.__cause__ = cyclic_outer
    assert utils._retryable_db_error_label(cyclic_outer) is None

    closed_err = SQLAlchemyError("connection was closed in the middle of operation")
    assert utils._retryable_db_error_label(closed_err) == "transient connection"


@pytest.mark.asyncio
async def test_plain_copy_undefined_table_retries_via_push_objects_seam(monkeypatch):
    """Plain COPY UndefinedTableError creates the missing table and retries through push_objects."""
    original_push_objects = utils.push_objects
    recursive_push = AsyncMock(return_value="plain-copy-retried")
    create_table = AsyncMock()
    monkeypatch.setattr(utils, "push_objects", recursive_push)
    monkeypatch.setattr(utils.db, "create_table", create_table)
    monkeypatch.setattr(utils.asyncio, "sleep", AsyncMock())

    driver = _CopyDriver(UndefinedTableError('relation "mrf.plain_missing" does not exist'))
    model_cls = SimpleNamespace(
        __tablename__="plain_missing",
        __table__=_fake_table(schema="mrf"),
        __my_index_elements__=["id"],
    )
    monkeypatch.setattr(utils.db, "acquire", lambda: _Acquire(driver))

    outcome = await original_push_objects([{"id": 1}, {"id": 2}], model_cls)
    assert outcome == "plain-copy-retried"
    create_table.assert_awaited_once()
    recursive_push.assert_awaited_once()
    assert recursive_push.await_args.kwargs["_missing_table_attempt"] == 1
    assert recursive_push.await_args.kwargs["use_copy"] is True


@pytest.mark.asyncio
async def test_plain_chunk_insert_missing_table_retries_batch_and_single_row(monkeypatch):
    """Both batch and row-by-row missing-table errors retry cleanly through push_objects."""
    original_push_objects = utils.push_objects
    recursive_push = AsyncMock(side_effect=["batch-retried", "row-retried"])
    monkeypatch.setattr(utils, "push_objects", recursive_push)
    monkeypatch.setattr(utils.db, "create_table", AsyncMock())
    monkeypatch.setattr(utils.asyncio, "sleep", AsyncMock())

    model_cls = SimpleNamespace(
        __tablename__="plain_chunk_missing",
        __table__=_fake_table(schema="mrf"),
        __my_index_elements__=["id"],
    )

    async def missing_batch(_statement):
        raise SQLAlchemyError('relation "plain_chunk_missing" does not exist')

    monkeypatch.setattr(utils.db, "insert", lambda _table: _InsertStatement(missing_batch))
    assert await original_push_objects([{"id": 1}, {"id": 2}], model_cls, use_copy=False) == "batch-retried"

    async def missing_on_row(statement):
        if isinstance(statement.payload, list):
            raise SQLAlchemyError("batch constraint error")
        raise SQLAlchemyError("UndefinedTableError: relation vanished")

    driver = _CopyDriver(TypeError("fallback to insert"))
    monkeypatch.setattr(utils.db, "acquire", lambda: _Acquire(driver))
    monkeypatch.setattr(utils.db, "insert", lambda _table: _InsertStatement(missing_on_row))
    assert await original_push_objects([{"id": 1}, {"id": 2}], model_cls, use_copy=True) == "row-retried"
    assert recursive_push.await_count == 2


@pytest.mark.asyncio
async def test_status_with_deadlock_retry_retries_deadlock_then_exhausts(monkeypatch):
    """Deadlock retries use bounded backoff and propagate once retries are exhausted."""
    attempts = []

    class _FlakyStatement:
        def __init__(self, fail_times: int) -> None:
            self.fail_times = fail_times

        async def status(self) -> str:
            attempts.append(len(attempts) + 1)
            if len(attempts) <= self.fail_times:
                raise SQLAlchemyError("deadlock detected")
            return "ok"

    monkeypatch.setattr(utils.asyncio, "sleep", AsyncMock())
    monkeypatch.setenv("HLTHPRT_DB_DEADLOCK_RETRIES", "2")
    assert await utils._status_with_deadlock_retry(_FlakyStatement(1), "retry_table") == "ok"
    assert len(attempts) == 2

    attempts.clear()
    monkeypatch.setenv("HLTHPRT_DB_DEADLOCK_RETRIES", "1")
    with pytest.raises(SQLAlchemyError, match="deadlock detected"):
        await utils._status_with_deadlock_retry(_FlakyStatement(5), "retry_table")
    assert len(attempts) == 2


def test_chunk_push_records_respects_driver_parameter_limits(monkeypatch):
    """Chunking caps rows per INSERT by both ROWS_PER_INSERT and MAX_INSERT_PARAMETERS."""
    monkeypatch.setattr(utils, "ROWS_PER_INSERT", 10)
    monkeypatch.setattr(utils, "MAX_INSERT_PARAMETERS", 6)
    monkeypatch.setattr(utils, "DRIVER_PARAM_LIMIT", 100)
    sample_entries = [{"a": idx, "b": idx, "c": idx} for idx in range(5)]
    chunks = list(utils._chunk_push_records(sample_entries))
    assert [len(chunk) for chunk in chunks] == [2, 2, 1]


def test_print_time_info_formats_naive_aware_and_missing_timestamps(capsys):
    """Verify print_time_info handles missing, naive UTC, and timezone-aware timestamps."""
    utils.print_time_info(None)
    missing_out = capsys.readouterr().out
    assert "Import timing unavailable" in missing_out

    naive_start = datetime.datetime.now(datetime.UTC).replace(tzinfo=None) - datetime.timedelta(seconds=5)
    utils.print_time_info(naive_start)
    naive_out = capsys.readouterr().out
    assert "Import Time Delta:" in naive_out
    assert "Import took" in naive_out

    aware_start = datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=10)
    utils.print_time_info(aware_start)
    aware_out = capsys.readouterr().out
    assert "Import Time Delta:" in aware_out


@pytest.mark.asyncio
async def test_plain_copy_fallback_undefined_table_and_row_build_isolation(monkeypatch):
    """COPY fallback propagates raw UndefinedTableError and isolates single-row builder errors."""
    model_cls = SimpleNamespace(
        __tablename__="fallback_parity",
        __table__=_fake_table(schema="mrf"),
        __my_index_elements__=["id"],
    )

    async def raise_undefined(_statement):
        raise UndefinedTableError('relation "fallback_parity" does not exist')

    driver = _CopyDriver(TypeError("fallback to insert"))
    monkeypatch.setattr(utils.db, "acquire", lambda: _Acquire(driver))
    monkeypatch.setattr(utils.db, "insert", lambda _table: _InsertStatement(raise_undefined))
    create_table = AsyncMock()
    monkeypatch.setattr(utils.db, "create_table", create_table)
    with pytest.raises(UndefinedTableError):
        await utils.push_objects([{"id": 1}, {"id": 2}], model_cls, use_copy=True)
    create_table.assert_not_awaited()

    inserted_rows: list[dict[str, int]] = []
    attempt_counts = [0]

    def flaky_insert(_table):
        attempt_counts[0] += 1
        if attempt_counts[0] == 1:
            raise SQLAlchemyError("first row statement build failed")

        async def _ok(statement):
            inserted_rows.append(statement.payload)

        return _InsertStatement(_ok)

    monkeypatch.setattr(utils.db, "insert", flaky_insert)
    assert await utils._insert_chunk_row_by_row([{"id": 1}, {"id": 2}], model_cls, ["id"]) is None
    assert inserted_rows == [{"id": 2}]

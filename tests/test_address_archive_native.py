# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for Rust-accelerated archive coverage and display formatting helpers."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process.ext import address_archive_native as archive_native
from process.ext import address_batch

SAMPLE_TUPLE = ("123 Main St", "Ste 200", "Austin", "TX", "78701", "US")
OTHER_TUPLE = ("500 Oak Ave", None, "Boston", "MA", "02101", "US")


def test_coverage_from_keyed_sql_reads_pre_alias_keyed_columns():
    query = archive_native.coverage_from_keyed_sql(staging='"data"."staging"', keyed_table='"keyed"')
    assert 'FROM "data"."staging" WHERE address_key IS NOT NULL' in query
    assert 'FROM "keyed"' in query
    assert "staged_address_key IS NULL" in query
    assert "line1_norm IS NOT NULL" in query
    assert "state_code IS NOT NULL" in query
    assert "zip5 IS NOT NULL" in query
    assert "country_code = 'US'" in query
    assert "addr_street_norm_v1" not in query


def test_insert_and_update_formatted_expr_variants():
    insert_join, insert_expr = archive_native.insert_archive_formatted_expr(None, '"data".addr_formatted_address_v2')
    assert insert_join == ""
    assert insert_expr.startswith('"data".addr_formatted_address_v2(d.first_line')

    update_join, update_expr = archive_native.update_archive_formatted_expr(None, '"data".addr_formatted_address_v2')
    assert update_join == ""
    assert "CASE WHEN :priority < c.display_priority" in update_expr

    native_insert_join, native_insert_expr = archive_native.insert_archive_formatted_expr(
        archive_native.FORMATTED_TEMP_TABLE, '"data".addr_formatted_address_v2'
    )
    assert f"LEFT JOIN {archive_native.FORMATTED_TEMP_TABLE} AS fmt" in native_insert_join
    assert "CASE WHEN fmt.is_accepted IS TRUE AND fmt.input_key = jsonb_build_array(" in native_insert_expr
    assert "THEN fmt.formatted_address ELSE" in native_insert_expr

    native_update_join, native_update_expr = archive_native.update_archive_formatted_expr(
        archive_native.FORMATTED_TEMP_TABLE, '"data".addr_formatted_address_v2'
    )
    assert f"LEFT JOIN {archive_native.FORMATTED_TEMP_TABLE} AS fmt" in native_update_join
    assert "CASE WHEN fmt.is_accepted IS TRUE AND fmt.input_key = jsonb_build_array(" in native_update_expr
    assert "CASE WHEN :priority < c.display_priority THEN d.first_line ELSE c.first_line END" in native_update_expr
    assert "THEN fmt.formatted_address ELSE" in native_update_expr


def test_format_bounded_address_tuples_chunks_and_skips_oversized(monkeypatch):
    monkeypatch.setattr(address_batch, "MAX_ROWS", 2)
    monkeypatch.setattr(address_batch, "MAX_FIELD_BYTES", 20)
    monkeypatch.setattr(address_batch, "MAX_INPUT_BYTES", 45)
    calls = []

    def fake_format(tuples_chunk):
        calls.append(list(tuples_chunk))
        return [(True, f"fmt:{entry[0]}") for entry in tuples_chunk]

    monkeypatch.setattr(address_batch, "format_address_batch", fake_format)
    oversized_field = ("x" * 25, None, "Austin", "TX", "78701", "US")
    oversized_tuple = ("12345678901234567890", "12345678901234567890", "1234567890", None, None, None)
    outcomes = archive_native.format_bounded_address_tuples(
        [SAMPLE_TUPLE, oversized_field, OTHER_TUPLE, oversized_tuple, SAMPLE_TUPLE]
    )
    assert outcomes == [
        (True, "fmt:123 Main St"),
        (False, None),
        (True, "fmt:500 Oak Ave"),
        (False, None),
        (True, "fmt:123 Main St"),
    ]
    assert len(calls) >= 2

    monkeypatch.setattr(address_batch, "format_address_batch", lambda chunk: None)
    assert archive_native.format_bounded_address_tuples([SAMPLE_TUPLE]) is None


class _FakeExecuteResult:
    def __init__(self, entries):
        self._entries = entries

    def all(self):
        return list(self._entries)


def _fake_session(*, probe_entries, header_batches, page_batches, has_copy_driver):
    executed_statements = []
    copied_batches = []
    header_iter = iter(header_batches)
    page_iter = iter(page_batches)

    async def copy_records_to_table(table_name, *, schema_name, columns, records):
        copied_batches.append((table_name, schema_name, columns, list(records)))

    driver = SimpleNamespace(copy_records_to_table=copy_records_to_table) if has_copy_driver else SimpleNamespace()

    async def get_raw_connection():
        return SimpleNamespace(driver_connection=driver)

    async def connection():
        return SimpleNamespace(get_raw_connection=get_raw_connection)

    async def execute(statement, params=None):
        sql_text = str(statement)
        executed_statements.append((sql_text, params))
        if "convert_to(" in sql_text:
            return _FakeExecuteResult(probe_entries)
        if "octet_length(" in sql_text and f"FROM {archive_native.FORMAT_INPUTS_TEMP_TABLE}" in sql_text:
            return _FakeExecuteResult(next(header_iter, []))
        if f"FROM {archive_native.FORMAT_INPUTS_TEMP_TABLE}" in sql_text:
            return _FakeExecuteResult(next(page_iter, []))
        return _FakeExecuteResult([])

    return SimpleNamespace(execute=execute, connection=connection), executed_statements, copied_batches


@pytest.mark.asyncio
async def test_prepare_formatted_archive_table_unavailable_or_unsupported(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: False)
    session, executed, _copied = _fake_session(
        probe_entries=[], header_batches=[], page_batches=[], has_copy_driver=False
    )
    assert (
        await archive_native.prepare_formatted_archive_table(
            session,
            archive='"data"."address_archive_v2"',
            dedup_table=archive_native.DEDUP_TEMP_TABLE,
            source_bit=1,
            priority=10,
        )
        is None
    )
    assert not executed

    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    session, executed, _copied = _fake_session(
        probe_entries=[(True, False)], header_batches=[], page_batches=[], has_copy_driver=False
    )
    assert (
        await archive_native.prepare_formatted_archive_table(
            session,
            archive='"data"."address_archive_v2"',
            dedup_table=archive_native.DEDUP_TEMP_TABLE,
            source_bit=1,
            priority=10,
        )
        is None
    )
    assert any(f"DROP TABLE IF EXISTS pg_temp.{archive_native.FORMAT_INPUTS_TEMP_TABLE}" in sql for sql, _ in executed)


@pytest.mark.asyncio
@pytest.mark.parametrize("has_copy_driver", [True, False])
async def test_prepare_formatted_archive_table_writes_via_copy_or_unnest(monkeypatch, has_copy_driver):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    monkeypatch.setattr(
        archive_native,
        "format_bounded_address_tuples",
        lambda tuples_list: [(True, "123 Main Street, Austin, TX 78701"), (False, None)][: len(tuples_list)],
    )
    cancel_check = AsyncMock()
    session, executed, copied = _fake_session(
        probe_entries=[(True,) * 12],
        header_batches=[[(1, 40, True), (2, 40, True)], []],
        page_batches=[[("uuid-1", "key-1", *SAMPLE_TUPLE), ("uuid-2", "key-2", *OTHER_TUPLE)]],
        has_copy_driver=has_copy_driver,
    )
    prepared_table = await archive_native.prepare_formatted_archive_table(
        session,
        archive='"data"."address_archive_v2"',
        dedup_table=archive_native.DEDUP_TEMP_TABLE,
        source_bit=2,
        priority=5,
        cancel_check=cancel_check,
    )
    assert prepared_table == archive_native.FORMATTED_TEMP_TABLE
    assert cancel_check.await_count == 2
    if has_copy_driver:
        assert len(copied) == 1
        assert copied[0][3] == [("uuid-1", "key-1", True, "123 Main Street, Austin, TX 78701")]
    else:
        assert not copied
        unnest_calls = [params for sql, params in executed if "unnest(" in sql]
        assert unnest_calls == [
            {"addr_keys": ["uuid-1"], "input_keys": ["key-1"], "labels": ["123 Main Street, Austin, TX 78701"]}
        ]


@pytest.mark.asyncio
async def test_prepare_formatted_archive_table_skips_oversized_rows_before_fetch(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    monkeypatch.setattr(address_batch, "MAX_INPUT_BYTES", 50)
    monkeypatch.setattr(
        archive_native,
        "format_bounded_address_tuples",
        lambda tuples_list: [(True, "123 Main Street, Austin, TX 78701")] * len(tuples_list),
    )
    session, executed, copied = _fake_session(
        probe_entries=[(True,) * 12],
        header_batches=[
            [(1, 100, False), (2, 20, True)],
            [(2, 20, True), (3, 40, True)],
            [(3, 40, True)],
            [],
        ],
        page_batches=[
            [("uuid-2", "key-2", *SAMPLE_TUPLE)],
            [("uuid-3", "key-3", *OTHER_TUPLE)],
        ],
        has_copy_driver=True,
    )
    prepared_table = await archive_native.prepare_formatted_archive_table(
        session,
        archive='"data"."address_archive_v2"',
        dedup_table=archive_native.DEDUP_TEMP_TABLE,
        source_bit=2,
        priority=5,
    )
    assert prepared_table == archive_native.FORMATTED_TEMP_TABLE
    page_fetches = [params for sql, params in executed if "row_id > :start_id AND row_id <= :end_id" in sql]
    assert page_fetches == [{"start_id": 1, "end_id": 2}, {"start_id": 2, "end_id": 3}]
    assert [copied_row[0] for _table, _schema, _cols, copied_rows in copied for copied_row in copied_rows] == [
        "uuid-2",
        "uuid-3",
    ]


@pytest.mark.asyncio
async def test_prepare_formatted_archive_table_drops_temp_on_native_failure(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    monkeypatch.setattr(archive_native, "format_bounded_address_tuples", lambda tuples_list: None)
    session, executed, _copied = _fake_session(
        probe_entries=[(True,) * 12],
        header_batches=[[(1, 40, True)]],
        page_batches=[[("uuid-1", "key-1", *SAMPLE_TUPLE)]],
        has_copy_driver=True,
    )
    prepared_table = await archive_native.prepare_formatted_archive_table(
        session,
        archive='"data"."address_archive_v2"',
        dedup_table=archive_native.DEDUP_TEMP_TABLE,
        source_bit=2,
        priority=5,
    )
    assert prepared_table is None
    assert any(f"DROP TABLE IF EXISTS pg_temp.{archive_native.FORMATTED_TEMP_TABLE}" in sql for sql, _ in executed)

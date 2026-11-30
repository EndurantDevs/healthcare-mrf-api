# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for Rust-accelerated OpenAddresses ZIP recovery and backfill staging."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import openaddresses_native as native
from process.ext import address_batch, address_canon


def _fake_db(*, all_batches=None, status_result="INSERT 0 2"):
    executed_status = []
    batch_iter = iter(all_batches or [])

    @asynccontextmanager
    async def transaction():
        yield

    async def all_query(statement, **params):
        return next(batch_iter, [])

    async def status_query(statement, **params):
        executed_status.append((statement, params))
        if statement.lstrip().startswith("INSERT INTO"):
            return status_result
        return "OK"

    return (
        SimpleNamespace(transaction=transaction, all=all_query, status=status_query),
        executed_status,
    )


def test_combine_house_and_street_matches_sql_null_propagation():
    assert native._combine_house_and_street("123", "Main St") == "123 Main St"
    assert native._combine_house_and_street(None, "Main St") is None
    assert native._combine_house_and_street("123", None) is None
    assert native._status_count("INSERT 0 7") == 7
    assert native._status_count(4) == 4
    assert native._status_count("CREATE INDEX") == 0


@pytest.mark.asyncio
async def test_restore_zip_bucket_returns_none_when_native_or_tx_unavailable(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: False)
    database, _ = _fake_db()
    assert (
        await native.restore_zip_bucket(
            database,
            schema="sample",
            stage_table="stage",
            recovery_table="recovery",
            bucket=1,
        )
        is None
    )

    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    mock_without_tx = SimpleNamespace(all=AsyncMock(), status=AsyncMock())
    assert (
        await native.restore_zip_bucket(
            mock_without_tx,
            schema="sample",
            stage_table="stage",
            recovery_table="recovery",
            bucket=1,
        )
        is None
    )


@pytest.mark.asyncio
async def test_restore_zip_bucket_keys_winners_in_rust_and_handles_empty(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    empty_db, _ = _fake_db(all_batches=[[]])
    assert (
        await native.restore_zip_bucket(
            empty_db,
            schema="sample",
            stage_table="stage",
            recovery_table="recovery",
            bucket=0,
        )
        == 0
    )

    winner_entries = [
        ("hash-1", "123", "Main Street", "Ste 200", "Austin", "TX", "78701"),
        ("hash-2", "500", "Oak Ave", None, "Boston", "MA", "02101"),
    ]
    database, executed = _fake_db(all_batches=[winner_entries, []], status_result="INSERT 0 2")
    restored = await native.restore_zip_bucket(
        database,
        schema="sample",
        stage_table="stage",
        recovery_table="recovery",
        bucket=3,
    )
    assert restored == 2
    key_inserts = [params for sql, params in executed if "oa_zip_restore_keys" in sql and "unnest(" in sql]
    assert len(key_inserts) == 1
    expected_ak = str(address_canon.address_key_v1("123 Main Street", "Ste 200", "Austin", "TX", "78701", "US"))
    expected_ik = address_canon.identity_key_v1("123 Main Street", "Ste 200", "Austin", "TX", "78701", "US")
    assert key_inserts[0]["hashes"] == ["hash-1", "hash-2"]
    assert key_inserts[0]["addr_keys"][0] == expected_ak
    assert key_inserts[0]["ident_keys"][0] == expected_ik
    stage_inserts = [sql for sql, _ in executed if 'INSERT INTO "sample"."stage"' in sql]
    assert len(stage_inserts) == 1
    assert "addr_key_v1" not in stage_inserts[0]
    assert "addr_identity_key_v1" not in stage_inserts[0]


@pytest.mark.asyncio
async def test_staged_backfill_missing_normalizes_once_and_skips_empty_shards(monkeypatch):
    monkeypatch.setattr(address_batch, "is_native_available", lambda: False)
    database, _ = _fake_db()
    async with native.staged_backfill_missing(
        database,
        schema="sample",
        archive_table="address_archive_v2",
        shard_filter="",
        filter_params_by_name={},
    ) as fallback_query:
        assert fallback_query is None

    monkeypatch.setattr(address_batch, "is_native_available", lambda: True)
    empty_db, _ = _fake_db(all_batches=[[]])
    async with native.staged_backfill_missing(
        empty_db,
        schema="sample",
        archive_table="address_archive_v2",
        shard_filter="",
        filter_params_by_name={},
    ) as empty_query:
        assert empty_query == ""

    key_one = uuid.uuid4()
    key_two = uuid.uuid4()
    key_blank = uuid.uuid4()
    candidate_entries = [
        (key_one, "123", "Main Street", None, "Austin", "TX", "78701"),
        (key_two, "500", "Oak Ave", "boston", "Ignored City", "MA", "02101"),
        (key_blank, "10", "---", None, "Austin", "TX", "78701"),
    ]
    populated_db, executed = _fake_db(all_batches=[candidate_entries, []])
    async with native.staged_backfill_missing(
        populated_db,
        schema="sample",
        archive_table="address_archive_v2",
        shard_filter="AND state_code = :backfill_state_code",
        filter_params_by_name={"backfill_state_code": "TX"},
    ) as staged_query:
        assert staged_query is not None and "oa_backfill_missing" in staged_query
        assert "live_arch.lat IS NULL AND live_arch.long IS NULL" in staged_query

    insert_params = [params for sql, params in executed if "oa_backfill_missing" in sql and "unnest(" in sql]
    assert len(insert_params) == 1
    assert insert_params[0]["addr_keys"] == [key_one, key_two]
    assert insert_params[0]["houses"] == ["123", "500"]
    assert insert_params[0]["streets"] == [
        address_canon.street_norm("Main Street", None),
        address_canon.street_norm("Oak Ave", None),
    ]
    assert insert_params[0]["cities"] == [address_canon.city_norm("Austin"), "boston"]
    assert any("DROP TABLE IF EXISTS pg_temp.oa_backfill_missing" in sql for sql, _ in executed[-1:])

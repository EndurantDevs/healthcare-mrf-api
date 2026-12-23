# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL tests for unbounded parallel aggregate fetches and lazy binding-audit totals."""

from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import pytest

from process import network_binding_audit_parallel as audit_parallel
from process import network_geo_search_office as office_mod
from process import network_phase_transactions as phases
from process.network_compact_layout import compact_identifier


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


@pytest.mark.asyncio
async def test_fetch_parallel_helpers_use_unbounded_fetch_and_preserve_fallbacks():
    """Verify fetch_parallel_row/val use limit=0 on asyncpg and fall back cleanly on test doubles."""
    fake_conn = SimpleNamespace(
        fetchrow=AsyncMock(return_value={"total": 7}),
        fetchval=AsyncMock(return_value=11),
    )
    assert await phases.fetch_parallel_row(fake_conn, "SELECT 7 AS total") == {"total": 7}
    assert await phases.fetch_parallel_val(fake_conn, "SELECT 11") == 11
    fake_conn.fetchrow.assert_awaited_once()
    fake_conn.fetchval.assert_awaited_once()

    dsn = _test_dsn()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                await conn.execute("CREATE TEMP TABLE parallel_fetch_empty (id bigint) ON COMMIT DROP")
                assert await phases.fetch_parallel_row(conn, "SELECT id FROM parallel_fetch_empty WHERE id = 1") is None
                assert await phases.fetch_parallel_val(conn, "SELECT id FROM parallel_fetch_empty WHERE id = 1") is None
                fetched_entry = await phases.fetch_parallel_row(conn, "SELECT $1::bigint AS a, $2::text AS b", 42, "ok")
                assert dict(fetched_entry) == {"a": 42, "b": "ok"}
                assert await phases.fetch_parallel_val(conn, "SELECT $1::bigint + 1", 41) == 42

                recorded_limits: list[tuple[str, int]] = []
                original_execute = asyncpg.Connection._execute

                async def _spy_execute(self, query, args, limit, timeout, **kwargs):
                    recorded_limits.append((query, limit))
                    return await original_execute(self, query, args, limit, timeout, **kwargs)

                probe_sql = "SELECT count(*)::bigint FROM generate_series(1, 10)"
                with patch.object(asyncpg.Connection, "_execute", new=_spy_execute):
                    assert await conn.fetchval(probe_sql) == 10
                    assert await conn.fetchrow(probe_sql) == (10,)
                    assert await phases.fetch_parallel_val(conn, probe_sql) == 10
                    assert await phases.fetch_parallel_row(conn, probe_sql) == (10,)
                assert [limit for _, limit in recorded_limits] == [1, 1, 0, 0]
            finally:
                await tx.rollback()
    finally:
        await pool.close()


class _QueryRecordingConn:
    """Delegate asyncpg calls while recording executed SQL for lazy-rescan assertions."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self.queries: list[str] = []

    async def execute(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.execute(query, *args)

    async def fetch(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetch(query, *args)

    async def fetchrow(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetchrow(query, *args)

    async def fetchval(self, query: str, *args):
        self.queries.append(query)
        return await self._conn.fetchval(query, *args)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("binding_rows", "hit_rows", "expected_orphans", "expected_duplicates", "expect_rescan"),
    [
        ([], [], 0, False, False),
        (
            [("loc_miss", "npi", "1000000001"), ("loc_miss", "npi", "1000000001")],
            [],
            2,
            False,
            True,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc2", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc2", "npi", "1000000002", 1)],
            0,
            False,
            False,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc2", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc1", "npi", "1000000001", 1), ("loc2", "npi", "1000000002", 1)],
            0,
            True,
            False,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc_miss", "npi", "1000000002"), ("loc_miss", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1)],
            2,
            False,
            True,
        ),
        (
            [("loc1", "npi", "1000000001"), ("loc_miss", "npi", "1000000002"), ("loc_miss", "npi", "1000000002")],
            [("loc1", "npi", "1000000001", 1), ("loc1", "npi", "1000000001", 1)],
            2,
            True,
            True,
        ),
    ],
)
async def test_binding_audit_lazy_target_sum_truth_table(
    binding_rows, hit_rows, expected_orphans, expected_duplicates, expect_rescan
):
    """Verify exact target_groups via CTAS tag, skipped empty index, and lazy sum(binding_rows) rescan."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"_pf_audit_truth_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            bindings_table = f"{schema}.provider_location_binding"
            await conn.execute(
                f"CREATE UNLOGGED TABLE {bindings_table} "
                "(location_key text NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL)"
            )
            if binding_rows:
                await conn.executemany(f"INSERT INTO {bindings_table} VALUES ($1, $2, $3)", binding_rows)
            recorder = _QueryRecordingConn(conn)
            targets_table, hits_table, target_groups = await audit_parallel._create_audit_scratch_tables(
                recorder, compact_identifier(schema), bindings_table
            )
            assert target_groups == len(set(binding_rows))
            assert not any("sum(binding_rows)" in sql_text for sql_text in recorder.queries)
            if target_groups == 0:
                assert not any("CREATE UNIQUE INDEX" in sql_text for sql_text in recorder.queries)
                assert expected_orphans == 0 and not expected_duplicates and not expect_rescan
                return
            assert any("CREATE UNIQUE INDEX" in sql_text for sql_text in recorder.queries)
            if hit_rows:
                await conn.executemany(
                    f"INSERT INTO {hits_table} (location_key, entity_type, entity_id, binding_rows) "
                    "VALUES ($1, $2, $3, $4)",
                    hit_rows,
                )
            recorder.queries.clear()
            orphans, has_duplicates = await audit_parallel._aggregate_audit_hits(
                recorder, hits_table, targets_table, None, target_groups
            )
            assert (orphans, has_duplicates) == (expected_orphans, expected_duplicates)
            rescanned = any(
                f"sum(binding_rows), 0)::bigint FROM {targets_table}" in sql_text for sql_text in recorder.queries
            )
            assert rescanned is expect_rescan
        finally:
            await tx.rollback()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_validate_office_map_bool_or_completeness_parity():
    """Verify COALESCE(bool_or(...), false) catches missing keys and accepts clean/empty maps."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"_pf_office_val_{uuid4().hex[:12]}"
    try:
        tx = conn.transaction()
        await tx.start()
        try:
            await conn.execute(f"CREATE SCHEMA {schema}")
            staged = f"{schema}.staged"
            office_map = f"{schema}.office_map"
            await conn.execute(
                f"CREATE UNLOGGED TABLE {staged} (npi text NOT NULL, address_key text NOT NULL, location_key text NOT NULL)"
            )
            await conn.execute(
                f"CREATE UNLOGGED TABLE {office_map} ("
                "npi text NOT NULL, address_key text NOT NULL, office_key text NOT NULL, office_location_keys text[])"
            )
            await office_mod._validate_office_map(conn, office_map, staged)

            await conn.executemany(
                f"INSERT INTO {staged} VALUES ($1, $2, $3)",
                [("1000000001", "a1", "l1"), ("1000000001", "a2", "l2")],
            )
            await conn.executemany(
                f"INSERT INTO {office_map} VALUES ($1, $2, $3, $4)",
                [
                    ("1000000001", "a1", "a1", ["l1", "l2"]),
                    ("1000000001", "a2", "a1", ["l1", "l2"]),
                ],
            )
            await office_mod._validate_office_map(conn, office_map, staged)

            await conn.execute(f"INSERT INTO {staged} VALUES ('1000000001', 'a1', 'l_extra')")
            with pytest.raises(ValueError, match="completeness invariant failed"):
                await office_mod._validate_office_map(conn, office_map, staged)

            await conn.execute(f"DELETE FROM {staged} WHERE location_key = 'l_extra'")
            await conn.execute(f"UPDATE {office_map} SET office_location_keys = NULL WHERE address_key = 'a1'")
            with pytest.raises(ValueError, match="cluster symmetry invariant failed"):
                await office_mod._validate_office_map(conn, office_map, staged)
        finally:
            await tx.rollback()
    finally:
        await conn.close()

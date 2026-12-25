# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Physical office union and actual slice matching preserve custom removals."""

import asyncio
import contextlib
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.schema import CreateTable

from db.models import EntityAddressUnified
from process import network_binding_audit_parallel as audit_parallel
from process import network_compact_offices as compact_offices
from process import network_phase_transactions as phases
from process import network_typed_membership_accounting as accounting
from process.network_address_projection import PinnedAddressSource
from process.network_compact_layout import CompactAddressRelation, compact_identifier
from process.network_compact_offices import CompactOfficeSourceError, CompactOfficeSources, pin_compact_office_sources
from tests.test_network_membership_slices_postgres import _candidate, _prepare
from tests.test_network_membership_slices_postgres import slice_db as slice_db


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


@pytest.fixture
async def compact_office_db(slice_db):
    fixture = slice_db
    await fixture.connection.execute(
        f"ALTER TABLE \"{fixture.source_schema}\".retained_addresses ADD COLUMN row_origin text NOT NULL DEFAULT 'base'"
    )
    fixture.target = await _candidate(fixture, [(42, 0), (88, 1)])
    namespace = '"' + fixture.target.schema_name + '"'
    await fixture.connection.execute(
        f'CREATE TABLE {namespace}.entity_address_unified (LIKE "{fixture.source_schema}".retained_addresses INCLUDING ALL)'
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.entity_address_unified VALUES('custom-office','manual','manual-provider','custom street','network_custom')"
    )
    site = uuid4()
    await fixture.connection.execute(
        f"UPDATE {namespace}.network_membership SET provider_system='manual',provider_id='manual-provider',location_id=$1 "
        "WHERE network_id=88",
        site,
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.provider_location_binding VALUES('manual','manual-provider',$1,'custom-office','manual','manual-provider')",
        site,
    )
    oid = await fixture.connection.fetchval(
        "SELECT to_regclass($1)::oid::bigint", namespace + ".entity_address_unified"
    )
    fixture.offices = CompactOfficeSources(
        fixture.source, CompactAddressRelation(fixture.target.schema_name, "entity_address_unified")
    )
    yield fixture


@pytest.mark.asyncio
async def test_actual_slices_match_public_and_manual_offices_without_copying_base(compact_office_db):
    fixture = compact_office_db
    async with fixture.connection.transaction():
        receipt = await _prepare(fixture, fixture.target, office_sources=fixture.offices)
    assert receipt.copied_edge_rows == receipt.distinct_memberships == 2
    rows = await fixture.connection.fetch(
        f'SELECT location_key FROM "{fixture.target.schema_name}".network_office_edge ORDER BY location_key'
    )
    assert [row["location_key"] for row in rows] == ["custom-office", "office-a"]
    assert (
        await fixture.connection.fetchval(f'SELECT count(*) FROM "{fixture.target.schema_name}".entity_address_unified')
        == 1
    )
    assert await fixture.connection.fetchval(f'SELECT count(*) FROM "{fixture.source_schema}".retained_addresses') == 4


@pytest.mark.asyncio
async def test_historical_custom_is_excluded_even_without_replacement(compact_office_db):
    fixture = compact_office_db
    await fixture.connection.execute(
        f"UPDATE \"{fixture.source_schema}\".retained_addresses SET row_origin='network_custom' WHERE location_key='office-c'"
    )
    async with fixture.connection.transaction():
        relation = await pin_compact_office_sources(
            fixture.connection, fixture.target, CompactOfficeSources(fixture.source)
        )
        rows = await fixture.connection.fetch(f"SELECT location_key FROM {relation} offices ORDER BY location_key")
    assert [row["location_key"] for row in rows] == ["office-a", "office-b", "office-d"]


@pytest.mark.asyncio
async def test_pin_reads_scored_custom_office_and_legacy_base_together(compact_office_db):
    fixture = compact_office_db
    table = '"' + fixture.target.schema_name + '".entity_address_unified'
    await fixture.connection.execute(f"ALTER TABLE {table} ADD COLUMN payer_positive_logits jsonb")
    await fixture.connection.execute(f"UPDATE {table} SET payer_positive_logits=$1::jsonb", '{"f:TEST":1.5}')
    async with fixture.connection.transaction():
        relation = await pin_compact_office_sources(fixture.connection, fixture.target, fixture.offices)
        rows = await fixture.connection.fetch(
            f"SELECT location_key,payer_positive_logits->>'f:TEST' AS weight FROM {relation} a"
        )
    weight_by_location = {row["location_key"]: row["weight"] for row in rows}
    assert weight_by_location.pop("custom-office") == "1.5"
    assert weight_by_location and set(weight_by_location.values()) == {None}


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["namespace", "shape", "origin", "collision"])
async def test_changed_custom_identity_or_public_collision_refuses_complete_match(compact_office_db, damage):
    fixture = compact_office_db
    custom = fixture.offices.custom
    table = '"' + fixture.target.schema_name + '".entity_address_unified'
    if damage == "namespace":
        custom = replace(custom, schema_name=fixture.source_schema)
    elif damage == "shape":
        await fixture.connection.execute(f"ALTER TABLE {table} ADD COLUMN unexpected text")
    elif damage == "origin":
        await fixture.connection.execute(f"UPDATE {table} SET row_origin='base'")
    else:
        await fixture.connection.execute(f"UPDATE {table} SET location_key='office-a'")
    async with fixture.connection.transaction():
        with pytest.raises(CompactOfficeSourceError):
            await pin_compact_office_sources(
                fixture.connection, fixture.target, CompactOfficeSources(fixture.source, custom)
            )
    assert await fixture.connection.fetchval("SELECT 1") == 1


class _TrackedBoundedPool:
    """Pool wrapper enforcing checkout timeout and recording peak concurrent acquisitions."""

    def __init__(self, pool: asyncpg.Pool, timeout: float, tracker_by_name: dict[str, int]) -> None:
        self._pool = pool
        self._timeout = timeout
        self._tracker_by_name = tracker_by_name

    @asynccontextmanager
    async def acquire(self, *, timeout=None):
        """Acquire a connection while asserting concurrent checkouts stay bounded."""
        effective = self._timeout if timeout is None else min(timeout, self._timeout)
        async with self._pool.acquire(timeout=effective) as connection:
            active = self._tracker_by_name["active"] + 1
            self._tracker_by_name["active"] = active
            self._tracker_by_name["peak"] = max(self._tracker_by_name["peak"], active)
            try:
                yield connection
            finally:
                self._tracker_by_name["active"] -= 1

    def __getattr__(self, name: str):
        return getattr(self._pool, name)


def _bounded_pool_factory(
    dsn: str, *, max_cap: int = 6, acquire_timeout: float = 15.0, tracker_by_name: dict[str, int] | None = None
):
    """Build a bounded asyncpg worker pool factory with optional concurrency telemetry."""
    counters_by_name = tracker_by_name if tracker_by_name is not None else {"active": 0, "peak": 0}

    @asynccontextmanager
    async def _open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, min(int(max_workers), max_cap)))
        try:
            yield _TrackedBoundedPool(pool, acquire_timeout, counters_by_name)
        finally:
            await pool.close()

    return _open_pool


@dataclass(frozen=True)
class _ParallelAuditFixture:
    base_schema: str
    cand_schema: str
    bindings_sql: str
    office_sources: compact_offices.CompactOfficeSources
    addr_sql: str


async def _seed_parallel_audit_addresses(conn: asyncpg.Connection, base_schema: str, cand_schema: str) -> None:
    """Create and populate >=64-page base and custom entity_address_unified tables."""
    for schema_name in (base_schema, cand_schema):
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        model_table = EntityAddressUnified.__table__.to_metadata(MetaData(), schema=schema_name)
        await conn.execute(str(CreateTable(model_table).compile(dialect=dialect())))
    await conn.execute(
        f"""INSERT INTO "{base_schema}".entity_address_unified (
            location_key, entity_type, entity_id, npi, entity_name, row_origin, checksum,
            type, address_precision, address_key, lat, long, state_name, city_name, zip5,
            postal_code, first_line, second_line, country_code, taxonomy_array, confidence_score
        )
        SELECT
            CASE WHEN i = 1 THEN '' WHEN i = 2 THEN 'café-ünicode-key' ELSE md5('base:' || i::text) END,
            'npi', (1000000000 + (i % 500))::text, 1000000000 + (i % 500),
            'Wide Audit Clinic ' || repeat('X', 200) || i::text, 'base', i,
            'practice', 'street',
            (substr(md5('a:' || i::text),1,8)||'-'||substr(md5('a:' || i::text),9,4)||'-'||
             substr(md5('a:' || i::text),13,4)||'-'||substr(md5('a:' || i::text),17,4)||'-'||
             substr(md5('a:' || i::text),21,12))::uuid,
            34.0, -118.0, 'CA', 'Metro', '90001', '90001', i::text || ' Main St', NULL, 'US', ARRAY[101], 80
        FROM generate_series(1, 2500) i"""
    )
    await conn.execute(
        f"""INSERT INTO "{cand_schema}".entity_address_unified (
            location_key, entity_type, entity_id, npi, entity_name, row_origin, checksum,
            type, address_precision, address_key, lat, long, state_name, city_name, zip5,
            postal_code, first_line, second_line, country_code, taxonomy_array, confidence_score
        )
        SELECT
            md5('custom:' || i::text), 'npi', (1000000000 + i)::text, 1000000000 + i,
            'Custom Clinic ' || i::text, 'network_custom', 900000 + i,
            'practice', 'street',
            (substr(md5('c:' || i::text),1,8)||'-'||substr(md5('c:' || i::text),9,4)||'-'||
             substr(md5('c:' || i::text),13,4)||'-'||substr(md5('c:' || i::text),17,4)||'-'||
             substr(md5('c:' || i::text),21,12))::uuid,
            37.7, -122.4, 'CA', 'Bay', '94107', '94107', i::text || ' Oak St', NULL, 'US', ARRAY[102], 88
        FROM generate_series(1, 20) i"""
    )


async def _seed_parallel_audit_bindings(conn: asyncpg.Connection, base_schema: str, cand_schema: str) -> None:
    """Create and populate >=64-page provider_location_binding with skewed multiplicity."""
    await conn.execute(
        f"""CREATE TABLE "{cand_schema}".provider_location_binding (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
            location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )
    await conn.execute(
        f"""INSERT INTO "{cand_schema}".provider_location_binding
        SELECT 'npi', (1000000000 + (a.checksum % 500))::text,
               (substr(md5('b:' || a.checksum::text || ':' || dup::text),1,8)||'-'||
                substr(md5('b:' || a.checksum::text || ':' || dup::text),9,4)||'-'||
                substr(md5('b:' || a.checksum::text || ':' || dup::text),13,4)||'-'||
                substr(md5('b:' || a.checksum::text || ':' || dup::text),17,4)||'-'||
                substr(md5('b:' || a.checksum::text || ':' || dup::text),21,12))::uuid,
               a.location_key, a.entity_type, a.entity_id
        FROM "{base_schema}".entity_address_unified a
        CROSS JOIN LATERAL generate_series(1, CASE WHEN a.checksum = 1 THEN 25 ELSE 3 END) dup
        UNION ALL
        SELECT 'npi', c.entity_id, c.address_key, c.location_key, c.entity_type, c.entity_id
        FROM "{cand_schema}".entity_address_unified c"""
    )
    await conn.execute(
        f'CREATE INDEX typed_office_location_idx ON "{cand_schema}".provider_location_binding '
        "(location_key, provider_system, provider_id)"
    )
    await conn.execute(f'ANALYZE "{base_schema}".entity_address_unified')
    await conn.execute(f'ANALYZE "{cand_schema}".entity_address_unified')
    await conn.execute(f'ANALYZE "{cand_schema}".provider_location_binding')


@asynccontextmanager
async def _parallel_audit_fixture(dsn: str):
    """Yield a connection and seeded >=64-page parallel binding audit fixture."""
    tag = uuid4().hex[:10]
    base_schema = f"test_aud_base_{tag}"
    cand_schema = f"network_candidate_{uuid4().hex}"
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_parallel_audit_addresses(conn, base_schema, cand_schema)
        await _seed_parallel_audit_bindings(conn, base_schema, cand_schema)
        office_sources = compact_offices.CompactOfficeSources(
            PinnedAddressSource(base_schema, "entity_address_unified", "ed-1"),
            CompactAddressRelation(cand_schema, "entity_address_unified"),
        )
        yield (
            conn,
            _ParallelAuditFixture(
                base_schema=base_schema,
                cand_schema=cand_schema,
                bindings_sql=f'"{cand_schema}".provider_location_binding',
                office_sources=office_sources,
                addr_sql=compact_offices.compact_bound_office_sql(office_sources),
            ),
        )
    finally:
        for schema_name in (base_schema, cand_schema):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _leftover_audit_table_count(conn: asyncpg.Connection, schema_name: str) -> int:
    return int(
        await conn.fetchval(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname LIKE '_binding_audit_%'",
            schema_name,
        )
        or 0
    )


async def _run_serial_and_parallel_audit(
    conn: asyncpg.Connection,
    dsn: str,
    fx: _ParallelAuditFixture,
    *,
    max_cap: int = 6,
    acquire_timeout: float = 15.0,
    tracker_by_name: dict[str, int] | None = None,
) -> tuple[tuple[int, bool], tuple[int, bool]]:
    """Run serial and parallel binding audits over the same fixture."""
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        serial_res = await accounting._orphan_bindings_audit(
            conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
        )
    pool_factory = _bounded_pool_factory(
        dsn, max_cap=max_cap, acquire_timeout=acquire_timeout, tracker_by_name=tracker_by_name
    )
    with phases.network_worker_pool_factory(pool_factory):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            parallel_res = await accounting._orphan_bindings_audit(
                conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
            )
    return serial_res, parallel_res


@pytest.mark.asyncio
async def test_parallel_binding_audit_targets_bidirectional_table_parity():
    """Verify serial and parallel _binding_audit_targets match row-for-row via bidirectional EXCEPT ALL."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        schema_ident = compact_identifier(fx.cand_schema)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            ser_tbl, _, ser_groups = await audit_parallel._create_audit_scratch_tables(
                conn, schema_ident, fx.bindings_sql, should_create_hits=False, targets_name="_ser_targets"
            )
            par_metrics_by_name: dict[str, int] = {}
            par_tbl, _, par_groups = await audit_parallel._create_audit_scratch_tables(
                conn,
                schema_ident,
                fx.bindings_sql,
                should_create_hits=False,
                pool_factory=_bounded_pool_factory(dsn),
                metrics_by_name=par_metrics_by_name,
                targets_name="_par_targets",
            )
            assert par_metrics_by_name == {"parallel_targets": 1, "target_workers": 6}
            assert ser_groups == par_groups == 2520
            assert await conn.fetchval(f"SELECT sum(binding_rows) FROM {par_tbl}") == 7542
            assert (
                await conn.fetchval(
                    f"SELECT count(*) FROM (SELECT * FROM {ser_tbl} EXCEPT ALL SELECT * FROM {par_tbl}) d"
                )
                == 0
            )
            assert (
                await conn.fetchval(
                    f"SELECT count(*) FROM (SELECT * FROM {par_tbl} EXCEPT ALL SELECT * FROM {ser_tbl}) d"
                )
                == 0
            )
            await conn.execute(f"DROP TABLE {ser_tbl}, {par_tbl}")


@pytest.mark.asyncio
async def test_parallel_binding_audit_targets_outcome_parity(caplog):
    """Verify parallel target build matches serial on clean, duplicate-only, weighted orphan, and grouped audits."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        with caplog.at_level(logging.INFO):
            serial_clean, parallel_clean = await _run_serial_and_parallel_audit(conn, dsn, fx)
        assert parallel_clean == serial_clean == (0, True)
        assert any("label='binding_audit_targets'" in msg and "parallel_targets=1" in msg for msg in caplog.messages)

        await conn.execute(
            f'INSERT INTO "{fx.cand_schema}".entity_address_unified '
            f'SELECT * FROM "{fx.base_schema}".entity_address_unified WHERE checksum = 5'
        )
        await conn.execute(
            f'UPDATE "{fx.cand_schema}".entity_address_unified SET row_origin = $1 '
            f'WHERE location_key = (SELECT location_key FROM "{fx.base_schema}".entity_address_unified WHERE checksum = 5)',
            "network_custom",
        )
        serial_dup, parallel_dup = await _run_serial_and_parallel_audit(conn, dsn, fx)
        assert parallel_dup == serial_dup == (0, False)

        await conn.execute(
            f"""INSERT INTO "{fx.cand_schema}".provider_location_binding VALUES
            ('npi', '1999999984', '00000000-0000-0000-0000-000000000011', md5('orphan:key'), 'npi', '1999999984'),
            ('npi', '1999999984', '00000000-0000-0000-0000-000000000012', md5('orphan:key'), 'npi', '1999999984'),
            ('npi', '1999999984', '00000000-0000-0000-0000-000000000013', md5('orphan:key'), 'npi', '1999999984')"""
        )
        await conn.execute(
            f'ALTER TABLE "{fx.cand_schema}".entity_address_unified DROP CONSTRAINT entity_address_unified_pkey'
        )
        serial_grouped, parallel_grouped = await _run_serial_and_parallel_audit(conn, dsn, fx)
        assert parallel_grouped == serial_grouped == (3, False)
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_parallel_binding_audit_bloated_empty_and_pool_clamping(caplog):
    """Verify pool clamping enforces concurrency bounds and bloated empty tables commit DROP."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        cap2_tracker_by_name = {"active": 0, "peak": 0}
        with caplog.at_level(logging.INFO):
            ser_res, par_cap2 = await _run_serial_and_parallel_audit(
                conn, dsn, fx, max_cap=2, acquire_timeout=0.5, tracker_by_name=cap2_tracker_by_name
            )
        assert par_cap2 == ser_res == (0, True)
        assert 1 <= cap2_tracker_by_name["peak"] <= 2
        assert any("label='binding_audit_targets'" in msg and "target_workers=2" in msg for msg in caplog.messages)

        cap1_tracker_by_name = {"active": 0, "peak": 0}
        caplog.clear()
        with caplog.at_level(logging.INFO):
            ser_res_1, par_cap1 = await _run_serial_and_parallel_audit(
                conn, dsn, fx, max_cap=1, acquire_timeout=0.5, tracker_by_name=cap1_tracker_by_name
            )
        assert par_cap1 == ser_res_1 == (0, True)
        assert cap1_tracker_by_name["peak"] <= 1
        assert any("label='binding_audit_targets'" in msg and "parallel_targets=0" in msg for msg in caplog.messages)

        await conn.execute(f"ALTER TABLE {fx.bindings_sql} SET (autovacuum_enabled = false)")
        await conn.execute(f"DELETE FROM {fx.bindings_sql}")
        caplog.clear()
        with (
            caplog.at_level(logging.INFO),
            pytest.raises(RuntimeError, match="outer_abort"),
            phases.network_worker_pool_factory(_bounded_pool_factory(dsn)),
        ):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                empty_res = await accounting._orphan_bindings_audit(
                    conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
                )
                assert empty_res == (0, True)
                raise RuntimeError("outer_abort")
        assert any("target_groups=0" in msg and "parallel_targets=1" in msg for msg in caplog.messages)
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_parallel_binding_audit_errors_and_proxy_cleanup(monkeypatch):
    """Verify rollback, post-phase, coordinator-locked, and PoolConnectionProxy cleanups leave zero tables."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        orig_sql = audit_parallel._target_shard_insert_sql

        def _failing_sql(targets: str, bindings: str, shard_count: int, shard_idx: int) -> str:
            return "SELECT 1 / 0" if shard_idx == 2 else orig_sql(targets, bindings, shard_count, shard_idx)

        with (
            monkeypatch.context() as patch_ctx,
            pytest.raises(asyncpg.DivisionByZeroError),
            phases.network_worker_pool_factory(_bounded_pool_factory(dsn)),
        ):
            patch_ctx.setattr(audit_parallel, "_target_shard_insert_sql", _failing_sql)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await accounting._orphan_bindings_audit(
                    conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
                )
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0

        # Swallowed error inside phased_transaction triggers post-phase cleanup on outer commit.
        with monkeypatch.context() as patch_ctx, phases.network_worker_pool_factory(_bounded_pool_factory(dsn)):
            patch_ctx.setattr(audit_parallel, "_target_shard_insert_sql", _failing_sql)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                with pytest.raises(asyncpg.DivisionByZeroError):
                    await accounting._orphan_bindings_audit(
                        conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
                    )
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0

        # Coordinator-locked failure on PoolConnectionProxy cleans up without deadlock.
        async def _locked_fail(c, targets_table, *_args, **_kwargs):
            await c.fetchval(f"SELECT count(*) FROM {targets_table}")
            raise RuntimeError("locked_proxy_fail")

        coord_pool = await asyncpg.create_pool(dsn, min_size=1, max_size=1)
        try:
            with (
                monkeypatch.context() as patch_ctx,
                pytest.raises(RuntimeError, match="locked_proxy_fail"),
                phases.network_worker_pool_factory(_bounded_pool_factory(dsn)),
            ):
                patch_ctx.setattr(audit_parallel, "_compute_orphan_count", _locked_fail)
                async with (
                    coord_pool.acquire() as proxy_conn,
                    phases.phased_transaction(proxy_conn, isolation="repeatable_read"),
                ):
                    await accounting._orphan_bindings_audit(
                        proxy_conn,
                        fx.bindings_sql,
                        fx.addr_sql,
                        compact_offices.OfficeRepin(proxy_conn, fx.office_sources),
                    )
        finally:
            await coord_pool.close()
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_parallel_binding_audit_live_and_independent_cancel(monkeypatch):
    """Verify repeated parent cancel and independent worker cancel drain pg_sleep shards cleanly."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        orig_sql = audit_parallel._target_shard_insert_sql
        sleep_started = asyncio.Event()

        def _sleeping_sql(targets: str, bindings: str, shard_count: int, shard_idx: int) -> str:
            if shard_idx == 0:
                sleep_started.set()
                return "SELECT pg_sleep(30)"
            return orig_sql(targets, bindings, shard_count, shard_idx)

        async def _run_audit() -> None:
            with phases.network_worker_pool_factory(_bounded_pool_factory(dsn)):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await accounting._orphan_bindings_audit(
                        conn, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(conn, fx.office_sources)
                    )

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(audit_parallel, "_target_shard_insert_sql", _sleeping_sql)
            task = asyncio.create_task(_run_audit())
            await asyncio.wait_for(sleep_started.wait(), timeout=5.0)
            await asyncio.sleep(0.05)
            task.cancel()
            await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=10.0)
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0

        def _cancel_peer_sql(_targets: str, _bindings: str, _shard_count: int, shard_idx: int) -> str:
            if shard_idx == 1:
                raise asyncio.CancelledError()
            return "SELECT pg_sleep(30)"

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(audit_parallel, "_target_shard_insert_sql", _cancel_peer_sql)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(_run_audit(), timeout=5.0)
        assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_phased_transaction_runs_cleanups_when_top_xact_is_failed():
    """Failed asyncpg Transaction rollback during phase restart still executes registered cleanups."""
    conn = await asyncpg.connect(_test_dsn())
    cleanup_events: list[str] = []
    try:

        async def _record_cleanup() -> None:
            cleanup_events.append("ran")

        with pytest.raises(asyncio.CancelledError):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                phases.register_phase_rollback_cleanup(conn, _record_cleanup)
                conn._top_xact._state = asyncpg.transaction.TransactionState.FAILED
                raise asyncio.CancelledError()
        assert cleanup_events == ["ran"]
        assert not conn.is_in_transaction()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_binding_audit_closed_coordinator_uses_pool_cleanup(monkeypatch):
    """Closed coordinator after committed targets falls back to pool drop for invocation-unique tables."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (inspector, fx):
        coord = await asyncpg.connect(dsn)

        async def _drop_coordinator(*_args, **_kwargs):
            await coord.close()
            raise RuntimeError("coordinator_lost")

        with (
            monkeypatch.context() as patch_ctx,
            pytest.raises(RuntimeError, match="coordinator_lost"),
            phases.network_worker_pool_factory(_bounded_pool_factory(dsn)),
        ):
            patch_ctx.setattr(audit_parallel, "_vacuum_analyze_targets", _drop_coordinator)
            async with phases.phased_transaction(coord, isolation="repeatable_read"):
                await accounting._orphan_bindings_audit(
                    coord, fx.bindings_sql, fx.addr_sql, compact_offices.OfficeRepin(coord, fx.office_sources)
                )
        assert await _leftover_audit_table_count(inspector, fx.cand_schema) == 0

        @contextlib.asynccontextmanager
        async def _failing_pool_factory(*_args, **_kwargs):
            raise RuntimeError("pool_unavailable")
            yield  # pragma: no cover

        assert (
            await audit_parallel._has_dropped_audit_tables_on_coordinator(
                coord, [f'"{fx.cand_schema}".nonexistent_scratch'], pool_factory=_failing_pool_factory
            )
            is False
        )


async def _assert_readonly_schema_declines(conn, schema: str, ok_table: str) -> None:
    ro_role = f"ro_audit_guard_{uuid4().hex[:8]}"
    with pytest.raises(RuntimeError, match="rollback_role"):
        async with conn.transaction():
            has_ro_role = False
            with contextlib.suppress(asyncpg.InsufficientPrivilegeError):
                async with conn.transaction():
                    await conn.execute(f'CREATE ROLE "{ro_role}" NOLOGIN')
                    await conn.execute(f'REVOKE ALL ON SCHEMA "{schema}" FROM PUBLIC')
                    await conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{ro_role}"')
                    await conn.execute(f'GRANT SELECT ON TABLE {ok_table} TO "{ro_role}"')
                    await conn.execute(f'SET LOCAL ROLE "{ro_role}"')
                    has_ro_role = True
            if has_ro_role:
                assert await audit_parallel._binding_table_audit_eligibility(conn, ok_table, ok_table) is None
            raise RuntimeError("rollback_role")


@pytest.mark.asyncio
async def test_parallel_binding_audit_collation_not_valid_and_privilege_guards():
    """Verify non-deterministic collations, PG18 NOT VALID NOT NULL, and read-only schemas decline safely."""
    conn = await asyncpg.connect(_test_dsn())
    schema = f"test_aud_guard_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        nv_table = f'"{schema}".nv_bindings'
        await conn.execute(
            f"CREATE TABLE {nv_table} (location_key text, entity_type text NOT NULL, entity_id text NOT NULL)"
        )
        await conn.execute(f"INSERT INTO {nv_table} VALUES (NULL, 'npi', '1000000001')")
        has_not_valid_setup = False
        with contextlib.suppress(asyncpg.PostgresError):
            await conn.execute(f"ALTER TABLE {nv_table} ADD CONSTRAINT nv_lk_nn NOT NULL location_key NOT VALID")
            has_not_valid_setup = True
        if has_not_valid_setup:
            assert await audit_parallel._can_hash_partition_location_key(conn, nv_table) is False

        has_nondet_setup = False
        ci_table = f'"{schema}".ci_bindings'
        with contextlib.suppress(asyncpg.PostgresError):
            await conn.execute(
                f"CREATE COLLATION \"{schema}\".ci_coll (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
            )
            await conn.execute(
                f'CREATE TABLE {ci_table} (location_key text COLLATE "{schema}".ci_coll NOT NULL, '
                "entity_type text NOT NULL, entity_id text NOT NULL)"
            )
            has_nondet_setup = True
        if has_nondet_setup:
            assert await audit_parallel._can_hash_partition_location_key(conn, ci_table) is False

        ok_table = f'"{schema}".ok_bindings'
        await conn.execute(
            f"CREATE TABLE {ok_table} (location_key text NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL)"
        )
        await _assert_readonly_schema_declines(conn, schema, ok_table)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _run_wave_count_pass(conn, dsn: str, base_rel: CompactAddressRelation, cfg):
    from process import network_ctid_waves as ctid_waves

    def _count_sql(resolved_base: str, ctid_clause: str) -> str:
        return f"SELECT count(*)::bigint AS rows FROM ONLY {resolved_base} a WHERE {ctid_clause}"

    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        outcome, shard_rows = await ctid_waves.run_address_ctid_wave_rows(
            conn,
            base_rel,
            shard_sql_builder=_count_sql,
            pool_factory=_bounded_pool_factory(dsn, max_cap=2),
            config=cfg,
        )
    return outcome, sum(int(entry["rows"]) for entry in shard_rows)


@pytest.mark.asyncio
async def test_ctid_wave_commit_interval_reuses_snapshot_and_commits_on_exit(monkeypatch):
    """Verify commit_interval_seconds reuses coordinator snapshot across waves while committing on final wave."""
    from process import network_ctid_waves as ctid_waves

    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        base_rel = CompactAddressRelation(fx.base_schema, "entity_address_unified")
        commit_events: list[int] = []
        orig_commit = ctid_waves.commit_phase

        async def _spied_commit(c, **kwargs):
            commit_events.append(1)
            return await orig_commit(c, **kwargs)

        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(ctid_waves, "commit_phase", _spied_commit)
            per_wave_cfg = ctid_waves.CtidWaveConfig(
                worker_count=2, wave_shards=2, min_pages=1, target_blocks_per_shard=8, commit_interval_seconds=0.0
            )
            per_wave_out, per_wave_total = await _run_wave_count_pass(conn, dsn, base_rel, per_wave_cfg)
            assert len(per_wave_out.wave_durations_s) >= 2
            assert len(commit_events) == len(per_wave_out.wave_durations_s)

            commit_events.clear()
            batched_cfg = ctid_waves.CtidWaveConfig(
                worker_count=2, wave_shards=2, min_pages=1, target_blocks_per_shard=8, commit_interval_seconds=60.0
            )
            batched_out, batched_total = await _run_wave_count_pass(conn, dsn, base_rel, batched_cfg)
            assert len(batched_out.wave_durations_s) == len(per_wave_out.wave_durations_s)
            assert len(commit_events) == 1 and batched_total == per_wave_total

            # Mid-run interval expiry commits before the final wave and re-pins for remaining waves.
            commit_events.clear()
            clock_ticks = [0.0]
            orig_exec = ctid_waves.execute_wave_workers

            async def _clocked_exec(*args, **kwargs):
                result = await orig_exec(*args, **kwargs)
                clock_ticks[0] += 0.015
                return result

            patch_ctx.setattr(ctid_waves, "_monotonic", lambda: clock_ticks[0])
            patch_ctx.setattr(ctid_waves, "execute_wave_workers", _clocked_exec)
            mid_cfg = ctid_waves.CtidWaveConfig(
                worker_count=2, wave_shards=2, min_pages=1, target_blocks_per_shard=4, commit_interval_seconds=0.025
            )
            mid_out, mid_total = await _run_wave_count_pass(conn, dsn, base_rel, mid_cfg)
            assert len(mid_out.wave_durations_s) >= 3
            assert 1 < len(commit_events) < len(mid_out.wave_durations_s)
            assert mid_total == per_wave_total


@pytest.mark.asyncio
async def test_binding_audit_direct_probe_fast_path_parity(monkeypatch, caplog):
    """Verify selective small-target PK probe fast path matches serial audit across clean, dup, and orphan cases."""
    dsn = _test_dsn()
    async with _parallel_audit_fixture(dsn) as (conn, fx):
        # Trim candidate bindings to a small selective subset so real threshold checks select direct PK probe.
        await conn.execute(
            f"DELETE FROM {fx.bindings_sql} "
            f"WHERE location_key NOT IN (SELECT DISTINCT location_key FROM {fx.bindings_sql} ORDER BY location_key LIMIT 20)"
        )
        with monkeypatch.context() as patch_ctx:
            patch_ctx.setattr(audit_parallel, "_DIRECT_PROBE_MIN_BASE_PAGES", 1)
            patch_ctx.setattr(audit_parallel, "_DIRECT_PROBE_PAGE_RATIO", 2)
            with caplog.at_level(logging.INFO):
                serial_clean, probe_clean = await _run_serial_and_parallel_audit(conn, dsn, fx)
            assert probe_clean == serial_clean == (0, True)
            assert any("label='binding_audit_waves'" in msg and "direct_probe=1" in msg for msg in caplog.messages)

            # Insert overlapping custom row (duplicate), distinct-triple same-location_key binding,
            # base row_origin='network_custom' exclusion, and 2 weighted orphan rows.
            bound_keys = [
                str(entry["location_key"])
                for entry in await conn.fetch(
                    f"SELECT DISTINCT location_key FROM {fx.bindings_sql} ORDER BY location_key LIMIT 3"
                )
            ]
            await conn.execute(
                f'INSERT INTO "{fx.cand_schema}".entity_address_unified '
                f'SELECT * FROM "{fx.base_schema}".entity_address_unified WHERE location_key = $1 '
                "ON CONFLICT (location_key) DO NOTHING",
                bound_keys[0],
            )
            await conn.execute(
                f'UPDATE "{fx.cand_schema}".entity_address_unified SET row_origin = $1 WHERE location_key = $2',
                "network_custom",
                bound_keys[0],
            )
            await conn.execute(
                f'UPDATE "{fx.base_schema}".entity_address_unified SET row_origin = $1 WHERE location_key = $2',
                "network_custom",
                bound_keys[1],
            )
            await conn.execute(
                f"""INSERT INTO "{fx.cand_schema}".provider_location_binding VALUES
                ('npi', '1999999982', '00000000-0000-0000-0000-000000000020', $1, 'npi', 'different-entity'),
                ('npi', '1999999981', '00000000-0000-0000-0000-000000000021', md5('probe:orphan'), 'npi', '1999999981'),
                ('npi', '1999999981', '00000000-0000-0000-0000-000000000022', md5('probe:orphan'), 'npi', '1999999981')""",
                bound_keys[2],
            )
            caplog.clear()
            with caplog.at_level(logging.INFO):
                serial_edge, probe_edge = await _run_serial_and_parallel_audit(conn, dsn, fx)
            assert probe_edge == serial_edge
            assert probe_edge[0] >= 3 and probe_edge[1] is False
            assert any("label='binding_audit_waves'" in msg and "direct_probe=1" in msg for msg in caplog.messages)
            assert await _leftover_audit_table_count(conn, fx.cand_schema) == 0

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for isolated logged-scratch typed office binding builds and adoption."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_binding_scratch_parallel as binding_scratch
from process import network_phase_transactions as phase_tx
from process import registry_typed_source_stage as typed_stage
from process.network_address_projection import _identifier
from process.network_phase_transactions import (
    held_phase,
    network_worker_pool_factory,
    phased_transaction,
)


def _pin_test_phase(conn: asyncpg.Connection) -> None:
    phase = phase_tx._phase(conn)
    assert phase is not None
    phase.descriptor = {"table": {"schema_name": "mrf", "table_name": "entity_address_unified"}}


pytestmark = pytest.mark.asyncio


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn


def _worker_pool_factory(dsn: str):
    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max_workers)
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


async def _seed_source_binding_tables(
    conn: asyncpg.Connection, source_row_groups: list[list[tuple[str, str, UUID, str, str, str]]]
) -> list[str]:
    relations: list[str] = []
    for rows in source_row_groups:
        table_name = f"src_bind_{uuid4().hex}"
        rel = "pg_temp." + _identifier(table_name)
        await conn.execute(
            f"CREATE TEMP TABLE {_identifier(table_name)}("
            "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
            "location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,"
            "PRIMARY KEY(provider_system,provider_id,location_id))"
        )
        if rows:
            await conn.executemany(f"INSERT INTO {rel} VALUES ($1,$2,$3,$4,$5,$6)", rows)
        relations.append(rel)
    return relations


def _fake_stage(scratch: binding_scratch.PrebuiltBindingScratch) -> SimpleNamespace:
    matches = SimpleNamespace(table_name=scratch.table_name, binding_scratch=scratch)
    return SimpleNamespace(office_matches=matches)


async def _is_advisory_lock_free(dsn: str, lock_key: str) -> bool:
    checker = await asyncpg.connect(dsn)
    try:
        async with checker.transaction():
            return bool(
                await checker.fetchval(
                    "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))", lock_key
                )
            )
    finally:
        await checker.close()


async def _assert_adopted_binding_catalog_parity(conn: asyncpg.Connection, candidate_schema: str) -> None:
    indexes = await conn.fetch(
        "SELECT indexname, indexdef FROM pg_indexes "
        "WHERE schemaname = $1 AND tablename = 'provider_location_binding' ORDER BY indexname",
        candidate_schema,
    )
    assert [entry["indexname"] for entry in indexes] == [
        "provider_location_binding_pkey",
        "typed_office_location_idx",
    ]
    assert "(location_key, provider_system, provider_id)" in indexes[1]["indexdef"]
    has_pk = await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid = $1::regclass AND contype = 'p')",
        f"{candidate_schema}.provider_location_binding",
    )
    assert has_pk is True
    reloptions = await conn.fetchval(
        "SELECT reloptions FROM pg_class WHERE oid = $1::regclass",
        f"{candidate_schema}.provider_location_binding",
    )
    assert reloptions == ["autovacuum_enabled=false"]


async def test_scratch_direct_build_parallel_index_and_atomic_adoption():
    """Direct UNION ALL + 2-worker parallel indexes adopt atomically with exact catalog parity and cleanup."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    candidate_schema = f"cand_bind_adopt_{uuid4().hex[:12]}"
    loc_a, loc_b, loc_c = uuid4(), uuid4(), uuid4()
    source_row_groups = [
        [("npi", "1000000001", loc_a, "lk-a", "npi", "1000000001")],
        [
            ("npi", "1000000002", loc_b, "lk-b", "npi", "1000000002"),
            ("npi", "1000000003", loc_c, "lk-c", "npi", "1000000003"),
        ],
    ]
    scratch = None
    try:
        await conn.execute(f"CREATE SCHEMA {candidate_schema}")
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                relations = await _seed_source_binding_tables(conn, source_row_groups)
                scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                assert scratch is not None
                for rel in relations:
                    assert int(await conn.fetchval(f"SELECT count(*) FROM {rel}")) == 0
                await typed_stage._copy_typed_offices(
                    conn, SimpleNamespace(schema_name=candidate_schema), _fake_stage(scratch)
                )
                assert scratch.is_adopted is True
                assert scratch.adopted_schema == candidate_schema
                assert scratch.relation_sql() == f'"{candidate_schema}"."provider_location_binding"'

        assert scratch.is_released is True
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", scratch.schema_name) is True
        assert await _is_advisory_lock_free(dsn, scratch.lock_key) is True
        stored_rows = await conn.fetch(
            f"SELECT provider_system,provider_id,location_id,location_key,entity_type,entity_id "
            f"FROM {candidate_schema}.provider_location_binding ORDER BY provider_id"
        )
        assert [tuple(entry) for entry in stored_rows] == [
            ("npi", "1000000001", loc_a, "lk-a", "npi", "1000000001"),
            ("npi", "1000000002", loc_b, "lk-b", "npi", "1000000002"),
            ("npi", "1000000003", loc_c, "lk-c", "npi", "1000000003"),
        ]
        await _assert_adopted_binding_catalog_parity(conn, candidate_schema)
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {candidate_schema} CASCADE")
        await conn.close()


async def test_scratch_duplicate_fallback_merges_benign_duplicates():
    """23505 on direct insert falls back to exact grouping and deduplicates benign duplicates."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    candidate_schema = f"cand_bind_dup_{uuid4().hex[:12]}"
    shared_loc, unique_loc = uuid4(), uuid4()
    try:
        await conn.execute(f"CREATE SCHEMA {candidate_schema}")
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                relations = await _seed_source_binding_tables(
                    conn,
                    [
                        [("npi", "2000000001", shared_loc, "lk-same", "npi", "2000000001")],
                        [
                            ("npi", "2000000001", shared_loc, "lk-same", "npi", "2000000001"),
                            ("npi", "2000000002", unique_loc, "lk-uniq", "npi", "2000000002"),
                        ],
                    ],
                )
                scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                assert scratch is not None
                await typed_stage._copy_typed_offices(
                    conn, SimpleNamespace(schema_name=candidate_schema), _fake_stage(scratch)
                )
                benign_schema, benign_lock = scratch.schema_name, scratch.lock_key

        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", benign_schema) is True
        assert await _is_advisory_lock_free(dsn, benign_lock) is True
        stored_rows = await conn.fetch(
            f"SELECT provider_id, location_key FROM {candidate_schema}.provider_location_binding ORDER BY provider_id"
        )
        assert [tuple(entry) for entry in stored_rows] == [("2000000001", "lk-same"), ("2000000002", "lk-uniq")]
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {candidate_schema} CASCADE")
        await conn.close()


async def test_scratch_duplicate_fallback_rejects_collision(monkeypatch):
    """Conflicting payloads across two graphs raise office_collision and clean up scratch."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    collide_loc = uuid4()
    created_scratches: list[binding_scratch.PrebuiltBindingScratch] = []
    real_acquire = binding_scratch._acquire_binding_scratch_lock

    async def _track_acquire(connection):
        acquired = await real_acquire(connection)
        if acquired is not None:
            created_scratches.append(acquired)
        return acquired

    monkeypatch.setattr(binding_scratch, "_acquire_binding_scratch_lock", _track_acquire)
    try:
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            with pytest.raises(ValueError, match="office_collision"):
                async with phased_transaction(conn):
                    _pin_test_phase(conn)
                    relations = await _seed_source_binding_tables(
                        conn,
                        [
                            [("npi", "3000000001", collide_loc, "lk-left", "npi", "3000000001")],
                            [("npi", "3000000001", collide_loc, "lk-right", "npi", "3000000001")],
                        ],
                    )
                    await binding_scratch.build_scratch_typed_bindings(conn, relations)
        assert len(created_scratches) == 1
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", created_scratches[0].schema_name) is True
        assert await _is_advisory_lock_free(dsn, created_scratches[0].lock_key) is True
    finally:
        await conn.close()


async def test_scratch_rollback_after_adopt_cleans_up_schema_and_lock():
    """Rollback after SET SCHEMA adoption drops the scratch schema and releases its advisory lock."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    candidate_schema = f"cand_bind_rb_{uuid4().hex[:12]}"
    loc_one = uuid4()
    rolled_scratch: binding_scratch.PrebuiltBindingScratch | None = None
    try:
        await conn.execute(f"CREATE SCHEMA {candidate_schema}")
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            with pytest.raises(RuntimeError, match="abort_after_adopt"):
                async with phased_transaction(conn):
                    _pin_test_phase(conn)
                    relations = await _seed_source_binding_tables(
                        conn, [[("npi", "4000000001", loc_one, "lk-rb", "npi", "4000000001")]]
                    )
                    scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                    assert scratch is not None
                    rolled_scratch = scratch
                    await typed_stage._copy_typed_offices(
                        conn, SimpleNamespace(schema_name=candidate_schema), _fake_stage(scratch)
                    )
                    raise RuntimeError("abort_after_adopt")

        assert rolled_scratch is not None
        assert rolled_scratch.adopted_schema is None
        assert rolled_scratch.is_adopted is False
        assert rolled_scratch.is_released is True
        with pytest.raises(RuntimeError, match="binding_scratch_released"):
            rolled_scratch.relation_sql()
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", rolled_scratch.schema_name) is True
        assert await _is_advisory_lock_free(dsn, rolled_scratch.lock_key) is True
        assert (
            await conn.fetchval("SELECT to_regclass($1) IS NULL", f"{candidate_schema}.provider_location_binding")
            is True
        )
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {candidate_schema} CASCADE")
        await conn.close()


async def test_scratch_deleted_rows_bypass_adoption_and_compact_via_copy():
    """When preservation strips rows from scratch bindings, copy into fresh table instead of adopting dead tuples."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    candidate_schema = f"cand_bind_prune_{uuid4().hex[:12]}"
    loc_one, loc_two = uuid4(), uuid4()
    try:
        await conn.execute(f"CREATE SCHEMA {candidate_schema}")
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                relations = await _seed_source_binding_tables(
                    conn,
                    [
                        [
                            ("npi", "5000000001", loc_one, "lk-1", "npi", "5000000001"),
                            ("npi", "5000000002", loc_two, "lk-2", "npi", "5000000002"),
                        ]
                    ],
                )
                scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                assert scratch is not None
                await conn.execute(f"DELETE FROM {scratch.relation_sql()} WHERE provider_id = '5000000002'")
                scratch.has_deleted_rows = True
                await typed_stage._copy_typed_offices(
                    conn, SimpleNamespace(schema_name=candidate_schema), _fake_stage(scratch)
                )
                assert scratch.is_adopted is False
                assert scratch.adopted_schema is None
                assert scratch.is_released is True
                with pytest.raises(RuntimeError, match="binding_scratch_released"):
                    scratch.relation_sql()
                pruned_schema, pruned_lock = scratch.schema_name, scratch.lock_key

        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", pruned_schema) is True
        assert await _is_advisory_lock_free(dsn, pruned_lock) is True
        stored_rows = await conn.fetch(f"SELECT provider_id FROM {candidate_schema}.provider_location_binding")
        assert [entry["provider_id"] for entry in stored_rows] == ["5000000001"]
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {candidate_schema} CASCADE")
        await conn.close()


async def test_scratch_cancelled_location_worker_rejects_partial_build(monkeypatch):
    """Independently cancelled location-index worker must fail the build instead of returning incomplete scratch."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    loc_one = uuid4()
    real_execute = binding_scratch._execute_binding_index_job

    async def _cancel_location_worker(worker_conn, job, **kwargs):
        if not job.is_pk_job:
            raise asyncio.CancelledError
        return await real_execute(worker_conn, job, **kwargs)

    created_scratches: list[binding_scratch.PrebuiltBindingScratch] = []
    real_acquire = binding_scratch._acquire_binding_scratch_lock

    async def _track_acquire(connection):
        acquired = await real_acquire(connection)
        if acquired is not None:
            created_scratches.append(acquired)
        return acquired

    monkeypatch.setattr(binding_scratch, "_acquire_binding_scratch_lock", _track_acquire)
    monkeypatch.setattr(binding_scratch, "_execute_binding_index_job", _cancel_location_worker)
    try:
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            with pytest.raises(RuntimeError, match="Parallel binding index queue built 1 of 2 indexes"):
                async with phased_transaction(conn):
                    _pin_test_phase(conn)
                    relations = await _seed_source_binding_tables(
                        conn, [[("npi", "6000000001", loc_one, "lk-1", "npi", "6000000001")]]
                    )
                    await binding_scratch.build_scratch_typed_bindings(conn, relations)
        assert len(created_scratches) == 1
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", created_scratches[0].schema_name) is True
        assert await _is_advisory_lock_free(dsn, created_scratches[0].lock_key) is True
    finally:
        await conn.close()


async def test_scratch_fatal_worker_error_propagates_unwrapped(monkeypatch):
    """Fatal index-worker failures propagate as bare exceptions outside except* and clean up scratch."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    loc_one = uuid4()
    real_execute = binding_scratch._execute_binding_index_job

    async def _fail_location_worker(worker_conn, job, **kwargs):
        if not job.is_pk_job:
            raise asyncpg.InsufficientPrivilegeError("simulated_worker_failure")
        return await real_execute(worker_conn, job, **kwargs)

    monkeypatch.setattr(binding_scratch, "_execute_binding_index_job", _fail_location_worker)
    try:
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            with pytest.raises(asyncpg.InsufficientPrivilegeError, match="simulated_worker_failure"):
                async with phased_transaction(conn):
                    _pin_test_phase(conn)
                    relations = await _seed_source_binding_tables(
                        conn, [[("npi", "6000000002", loc_one, "lk-2", "npi", "6000000002")]]
                    )
                    await binding_scratch.build_scratch_typed_bindings(conn, relations)
    finally:
        await conn.close()


async def test_scratch_sibling_cancel_during_duplicate_still_runs_fallback(monkeypatch):
    """QueryCanceledError raised on a cancelling sibling during 23505 still falls back to grouped rebuild."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    candidate_schema = f"cand_bind_sib_{uuid4().hex[:12]}"
    shared_loc = uuid4()
    real_execute = binding_scratch._execute_binding_index_job
    gate = asyncio.Event()
    triggered_jobs: list[str] = []

    async def _race_sibling_cancel(worker_conn, job, *, duplicate_event, should_allow_duplicate, **kwargs):
        if not job.is_pk_job and should_allow_duplicate and not triggered_jobs:
            triggered_jobs.append(job.name)
            gate.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                raise asyncpg.QueryCanceledError("canceling statement due to user request") from None
        if job.is_pk_job and should_allow_duplicate:
            await gate.wait()
        return await real_execute(
            worker_conn,
            job,
            duplicate_event=duplicate_event,
            should_allow_duplicate=should_allow_duplicate,
            **kwargs,
        )

    monkeypatch.setattr(binding_scratch, "_execute_binding_index_job", _race_sibling_cancel)
    try:
        await conn.execute(f"CREATE SCHEMA {candidate_schema}")
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                relations = await _seed_source_binding_tables(
                    conn,
                    [
                        [("npi", "7000000001", shared_loc, "lk-sib", "npi", "7000000001")],
                        [("npi", "7000000001", shared_loc, "lk-sib", "npi", "7000000001")],
                    ],
                )
                scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                assert scratch is not None
                await typed_stage._copy_typed_offices(
                    conn, SimpleNamespace(schema_name=candidate_schema), _fake_stage(scratch)
                )
        stored_rows = await conn.fetch(f"SELECT provider_id FROM {candidate_schema}.provider_location_binding")
        assert [entry["provider_id"] for entry in stored_rows] == ["7000000001"]
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {candidate_schema} CASCADE")
        await conn.close()


async def test_scratch_held_phase_skips_scratch_preserving_on_commit_drop():
    """Inside held_phase, build_scratch_typed_bindings returns None without dropping ON COMMIT DROP tables."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    loc_one = uuid4()
    try:
        with network_worker_pool_factory(_worker_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                relations = await _seed_source_binding_tables(
                    conn, [[("npi", "8000000001", loc_one, "lk-hold", "npi", "8000000001")]]
                )
                await conn.execute("CREATE TEMP TABLE hold_probe(id integer) ON COMMIT DROP")
                await conn.execute("INSERT INTO hold_probe VALUES (42)")
                with held_phase(conn):
                    scratch = await binding_scratch.build_scratch_typed_bindings(conn, relations)
                    assert scratch is None
                    assert int(await conn.fetchval("SELECT id FROM hold_probe")) == 42
    finally:
        await conn.close()


async def test_sweep_orphaned_binding_build_schemas_respects_marker_and_locks():
    """Orphan sweep drops only unlocked marker-verified scratch schemas and leaves active or foreign schemas intact."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    locker = await asyncpg.connect(dsn)
    orphan_schema = f"binding_build_scratch_{uuid4().hex}"
    active_schema = f"binding_build_scratch_{uuid4().hex}"
    foreign_schema = f"binding_build_scratch_{uuid4().hex}"
    try:
        for schema_name in (orphan_schema, active_schema, foreign_schema):
            await conn.execute(f"CREATE SCHEMA {schema_name}")
        for schema_name in (orphan_schema, active_schema):
            await conn.execute(f"CREATE TABLE {schema_name}._binding_build_scratch_v1(id boolean NOT NULL)")
            await conn.execute(
                f"CREATE TABLE {schema_name}.provider_location_binding("
                "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
                "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
            )
        await conn.execute(
            f"CREATE UNIQUE INDEX provider_location_binding_pkey "
            f"ON {orphan_schema}.provider_location_binding(provider_system,provider_id,location_id)"
        )
        await conn.execute(
            f"ALTER TABLE {orphan_schema}.provider_location_binding "
            "ADD PRIMARY KEY USING INDEX provider_location_binding_pkey"
        )
        await conn.execute(
            f"CREATE INDEX typed_office_location_idx "
            f"ON {orphan_schema}.provider_location_binding(location_key,provider_system,provider_id)"
        )
        await conn.execute(f"CREATE TABLE {foreign_schema}.unexpected_table(id integer)")

        active_lock = "binding_build_scratch:" + active_schema
        assert (
            await locker.fetchval(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", active_lock
            )
            is True
        )
        assert await binding_scratch._has_dropped_orphan_binding_schema(conn, orphan_schema) is True
        assert await binding_scratch._has_dropped_orphan_binding_schema(conn, active_schema) is False
        assert await binding_scratch._has_dropped_orphan_binding_schema(conn, foreign_schema) is False
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", orphan_schema) is True
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NOT NULL", active_schema) is True
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NOT NULL", foreign_schema) is True
    finally:
        await locker.close()
        for schema_name in (orphan_schema, active_schema, foreign_schema):
            await conn.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
        await conn.close()

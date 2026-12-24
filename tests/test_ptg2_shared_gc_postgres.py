# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from db.connection import Database
from process.ptg_parts import ptg2_shared_gc as shared_gc
from process.ptg_parts import ptg2_source_snapshot_gc as source_snapshot_gc
from process.ptg_parts import snapshot_cleanup
from tests.ptg2_shared_gc_postgres_support import (
    _assert_completed_v4_abandonment,
    _assert_gc_fixture_storage,
    _assert_partial_v4_abandonment,
    _assert_v4_history_cleanup_defers,
    _cancel_after_build_pin_batch,
    _create_gc_block_schema,
    _create_gc_layout_schema,
    _create_snapshot_history_gc,
    _create_v4_abandonment_schema,
    _drop_test_schema_and_disconnect,
    _gc_finalizer_map_pack,
    _insert_gc_block_fixture,
    _insert_gc_layout_fixture,
    _insert_v4_abandonment_fixture,
    _release_and_sweep_gc_fixture,
    _snapshot_history_gc_scope,
)
from tests.ptg2_shared_gc_test_support import (
    _hash,
    _patch_v4_abandonment_pipeline,
    _SharedGCExecutor,
    _SourceGCProjectionExecutor,
)


@pytest.mark.asyncio
async def test_real_postgres_v4_abandonment_resumes_after_cancellation(
    monkeypatch,
):
    """A canceled bounded cleanup keeps reachability and resumes exactly."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")

    database = Database()
    schema_name = f"ptg2_v4_abandon_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    build_token = "a" * 32
    await database.connect()
    monkeypatch.setattr(shared_gc, "db", database)
    try:
        async with database.acquire() as connection:
            await connection.status(f"CREATE SCHEMA {schema}")
            await _create_v4_abandonment_schema(connection, schema)
            block_hashes = await _insert_v4_abandonment_fixture(
                connection,
                schema,
                build_token=build_token,
            )
            await _create_snapshot_history_gc(connection, schema, (77, 78))

        with pytest.raises(asyncio.CancelledError):
            await shared_gc.abandon_owned_v4_layout(
                schema_name=schema_name,
                snapshot_key=77,
                build_token=build_token,
                grace_seconds=60,
                progress_callback=_cancel_after_build_pin_batch,
                options=shared_gc.PTG2V4AbandonmentOptions(batch_rows=2),
            )
        await _assert_partial_v4_abandonment(
            database,
            schema,
            build_token=build_token,
        )

        await _assert_v4_history_cleanup_defers(schema_name, build_token)
        resumed = await shared_gc.abandon_owned_v4_layout(
            schema_name=schema_name,
            snapshot_key=77,
            build_token=build_token,
            grace_seconds=60,
            options=shared_gc.PTG2V4AbandonmentOptions(batch_rows=2),
        )

        expected_stored_bytes = 4 + len(_gc_finalizer_map_pack(_hash(35))[1])
        assert resumed == shared_gc.PTG2SharedLayoutGCStats(1, 5, expected_stored_bytes)
        await _assert_completed_v4_abandonment(
            database,
            schema,
            block_hashes,
        )
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


@pytest.mark.asyncio
async def test_real_postgres_history_cleanup_is_bounded_and_keeps_other_snapshots():
    """Each committed set-delete advances only its admitted snapshot and heap budget."""
    async with _snapshot_history_gc_scope() as (database, schema_name, schema):
        async with database.acquire() as connection:
            await connection.status(f"DELETE FROM {schema}.ptg2_v3_snapshot_binding WHERE snapshot_key=10")
        for remaining in (3, 1, 0):
            async with database.acquire() as connection:
                stats = await shared_gc._release_layouts_ready(
                    connection,
                    schema_name=schema_name,
                    building_max_age_seconds=21600,
                    grace_seconds=60,
                    max_layouts=1,
                    layout_keys=(10,),
                    dense_batch_rows=2,
                )
                assert stats.logical_layout_count == int(remaining == 0)
            async with database.acquire() as connection:
                for table in ("ptg2_v4_npi_scope", "ptg2_v4_provider_component"):
                    assert (
                        await connection.scalar(f"SELECT count(*) FROM {schema}.{table} WHERE snapshot_key=10")
                        == remaining
                    )
                    assert await connection.scalar(f"SELECT count(*) FROM {schema}.{table} WHERE snapshot_key=20") == 5
        async with database.acquire() as connection:
            assert (
                await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_snapshot_layout WHERE snapshot_key=20")
                == 1
            )


@pytest.mark.asyncio
async def test_real_postgres_cleanup_fences_gc_without_locking_each_cas_row():
    """A cleanup step excludes the sweeper while leaving referenced CAS rows unlocked."""
    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("requires disposable PostgreSQL GC tests")
    database, contender = Database(), Database()
    schema_name = f"ptg_gc_fence_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    await contender.connect()
    try:
        async with database.acquire() as connection:
            await connection.status(f"CREATE SCHEMA {schema}")
            await connection.status(
                f"CREATE TABLE {schema}.ptg2_v3_block(block_hash bytea PRIMARY KEY,stored_byte_count bigint)"
            )
            await connection.status(f"INSERT INTO {schema}.ptg2_v3_block VALUES(:hash,7)", hash=_hash(44))
        context = shared_gc._owned_v4_abandonment_context(
            schema_name=schema_name,
            snapshot_key=77,
            build_token="owned",
            grace_seconds=60,
            options=shared_gc.PTG2V4AbandonmentOptions(),
        )

        async def inspect_step(connection):
            assert await shared_gc._owned_v4_stored_bytes(connection, context=context, block_hashes=(_hash(44),)) == 7
            async with contender.acquire() as other:
                assert not await other.scalar("SELECT pg_try_advisory_xact_lock(hashtext('ptg2_source_pointer_gc_v1'))")
                assert (
                    await other.scalar(f"SELECT stored_byte_count FROM {schema}.ptg2_v3_block FOR UPDATE NOWAIT") == 7
                )

        async with database.acquire() as connection:
            await shared_gc._run_owned_v4_step(inspect_step, context=context, executor=connection, step_guard=None)
        async with contender.acquire() as other:
            assert await other.scalar("SELECT pg_try_advisory_xact_lock(hashtext('ptg2_source_pointer_gc_v1'))")
    finally:
        await contender.disconnect()
        await _drop_test_schema_and_disconnect(database, schema)


@pytest.mark.asyncio
async def test_real_postgres_candidate_scoped_release_and_sweep_sql():
    """Exercise candidate-scoped layout release and block sweep in PostgreSQL."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1 for the isolated PostgreSQL test")

    database = Database()
    schema_name = f"ptg2_shared_gc_test_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    block_hash = _hash(20)
    unrelated_hash = _hash(21)
    await database.connect()
    try:
        async with database.acquire() as connection:
            await connection.status(f"CREATE SCHEMA {schema}")
            await _create_gc_layout_schema(connection, schema)
            await _create_gc_block_schema(connection, schema)
            await _insert_gc_layout_fixture(connection, schema)
            await _insert_gc_block_fixture(
                connection,
                schema,
                block_hash,
                unrelated_hash,
            )
        await _release_and_sweep_gc_fixture(
            database,
            schema_name,
            schema,
            block_hash,
        )
        await _assert_gc_fixture_storage(database, schema)
    finally:
        try:
            async with database.acquire() as connection:
                await connection.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            await database.disconnect()


@pytest.mark.asyncio
async def test_real_postgres_history_cleanup_rejects_bound_pinned_and_unauthorized():
    """The definer repeats layout admission and rejects unrelated role authority."""
    async with _snapshot_history_gc_scope() as (database, _schema_name, schema):
        cleanup_sql = f"SELECT {schema}.delete_ptg_snapshot_history(10,2,21600)"
        async with database.acquire() as connection:
            assert not await connection.scalar(cleanup_sql)
            await connection.status(f"DELETE FROM {schema}.ptg2_v3_snapshot_binding WHERE snapshot_key=10")
            await connection.status(
                f"INSERT INTO {schema}.ptg2_block_build_pin VALUES(10,'active','pin',:hash,now()+INTERVAL '1 hour')",
                hash=_hash(99),
            )
            assert not await connection.scalar(cleanup_sql)
            assert (
                await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v4_npi_scope WHERE snapshot_key=10") == 5
            )
        role_name = f"ptg_gc_reader_{uuid.uuid4().hex}"
        async with database.acquire() as connection:
            await connection.status(f"CREATE ROLE {role_name} NOLOGIN")
            await connection.status(f"GRANT USAGE ON SCHEMA {schema} TO {role_name}")
        try:
            with pytest.raises(Exception, match="ptg_snapshot_gc_authority"):
                async with database.acquire() as connection:
                    await connection.status(f"SET LOCAL ROLE {role_name}")
                    await connection.scalar(cleanup_sql)
        finally:
            async with database.acquire() as connection:
                await connection.status(f"REVOKE USAGE ON SCHEMA {schema} FROM {role_name}")
                await connection.status(f"DROP ROLE {role_name}")


@pytest.mark.asyncio
async def test_real_postgres_history_cleanup_aggregate_budget_and_timeout_rollback():
    """A timeout undoes one batch while earlier bounded progress stays committed."""
    async with _snapshot_history_gc_scope() as (database, schema_name, schema):
        async with database.acquire() as connection:
            await connection.status(f"DELETE FROM {schema}.ptg2_v3_snapshot_binding")
            assert not await shared_gc._empty_snapshot_history_keys(
                connection,
                schema_name=schema_name,
                snapshot_keys=(10, 20),
                batch_rows=3,
                building_max_age_seconds=21600,
            )
            assert await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v4_npi_scope") == 8
        with pytest.raises(Exception, match="statement timeout"):
            async with database.acquire() as connection:
                await connection.scalar(f"SELECT {schema}.delete_ptg_snapshot_history(10,2,21600)")
                await connection.status("SET LOCAL statement_timeout='30ms'")
                await connection.scalar("SELECT pg_sleep(1)")
        async with database.acquire() as connection:
            for table_name in ("ptg2_v4_npi_scope", "ptg2_v4_provider_component"):
                assert await connection.scalar(f"SELECT count(*) FROM {schema}.{table_name}") == 8


@pytest.mark.asyncio
async def test_real_postgres_history_cleanup_detects_private_catalog_for_lifecycle_role():
    """A function-only lifecycle role detects private storage and drains bounded batches."""
    async with _snapshot_history_gc_scope() as (database, schema_name, schema):
        role_name = f"ptg_gc_lifecycle_{uuid.uuid4().hex}"
        signature = f"{schema}.delete_ptg_snapshot_history(bigint,integer,integer,text)"
        async with database.acquire() as connection:
            await connection.status(f"CREATE ROLE {role_name} NOLOGIN")
            await connection.status(f"GRANT USAGE ON SCHEMA {schema} TO {role_name}")
            await connection.status(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
            await connection.status(f"GRANT EXECUTE ON FUNCTION {signature} TO {role_name}")
            await connection.status(
                f"INSERT INTO {schema}.ptg2_snapshot_lifecycle_writer VALUES(:role)",
                role=role_name,
            )
            await connection.status(f"DELETE FROM {schema}.ptg2_v3_snapshot_binding WHERE snapshot_key=10")
            for remaining in (3, 1, 0):
                await connection.status(f"SET LOCAL ROLE {role_name}")
                assert (
                    await connection.scalar(
                        "SELECT count(*) FROM information_schema.tables WHERE table_schema=:schema "
                        "AND table_name='ptg2_snapshot_lifecycle_writer'",
                        schema=schema_name,
                    )
                    == 0
                )
                empty_keys = await shared_gc._empty_snapshot_history_keys(
                    connection,
                    schema_name=schema_name,
                    snapshot_keys=(10,),
                    batch_rows=2,
                    building_max_age_seconds=21600,
                )
                assert empty_keys == ([10] if remaining == 0 else [])
                await connection.status("RESET ROLE")
                for table in ("ptg2_v4_npi_scope", "ptg2_v4_provider_component"):
                    assert (
                        await connection.scalar(f"SELECT count(*) FROM {schema}.{table} WHERE snapshot_key=10")
                        == remaining
                    )
                    assert await connection.scalar(f"SELECT count(*) FROM {schema}.{table} WHERE snapshot_key=20") == 5
            await connection.status(f"REVOKE EXECUTE ON FUNCTION {signature} FROM {role_name}")
            await connection.status(f"REVOKE USAGE ON SCHEMA {schema} FROM {role_name}")
            await connection.status(f"DROP ROLE {role_name}")


async def _make_two_partition_dense_table(connection, schema: str, table_name: str, extra_cols: str = "") -> None:
    col_sql = f", {extra_cols}" if extra_cols else ""
    await connection.status(f'DROP TABLE IF EXISTS {schema}."{table_name}"')
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}" (snapshot_key bigint NOT NULL{col_sql}) PARTITION BY LIST (snapshot_key)'
    )
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}_p10" PARTITION OF {schema}."{table_name}" FOR VALUES IN (10)'
    )
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}_p20" PARTITION OF {schema}."{table_name}" FOR VALUES IN (20)'
    )


async def _assert_identical_ctid_across_partitions(connection, schema: str, table_name: str) -> None:
    rows = await connection.all(
        f"SELECT snapshot_key, tableoid::oid AS oid_val, ctid::text AS tid_val "
        f'FROM {schema}."{table_name}" ORDER BY snapshot_key'
    )
    assert len(rows) == 2
    assert rows[0][2] == "(0,1)" and rows[1][2] == "(0,1)"
    assert rows[0][1] != rows[1][1]


async def _setup_two_partition_gc_schema(connection, schema: str, dense_table: str) -> None:
    await connection.status(f"CREATE SCHEMA {schema}")
    await _create_v4_abandonment_schema(connection, schema)
    await connection.status(
        f"CREATE TABLE {schema}.ptg2_snapshot (snapshot_id varchar(96) PRIMARY KEY, manifest jsonb)"
    )
    for col_ddl in (
        "created_at timestamptz NOT NULL DEFAULT now()",
        "heartbeat_at timestamptz NOT NULL DEFAULT now()",
        "lease_until timestamptz",
    ):
        await connection.status(f"ALTER TABLE {schema}.ptg2_v3_snapshot_layout ADD COLUMN IF NOT EXISTS {col_ddl}")
    await connection.status(
        f"ALTER TABLE {schema}.ptg2_layout_build_candidate ADD COLUMN IF NOT EXISTS cleanup_pending_at timestamptz"
    )
    await _make_two_partition_dense_table(connection, schema, dense_table, "code_key bigint DEFAULT 1")
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v3_snapshot_layout "
        "(snapshot_key, generation, state, build_token) "
        "VALUES (10, :gen, 'building', 'tok-10'), (20, :gen, 'sealed', 'tok-20')",
        gen=shared_gc.PTG2_V4_SHARED_GENERATION,
    )
    await connection.status(
        f"INSERT INTO {schema}.ptg2_layout_build_candidate (snapshot_key, semantic_fingerprint) VALUES (10, :fp)",
        fp=_hash(10),
    )
    await connection.status(f'INSERT INTO {schema}."{dense_table}" (snapshot_key, code_key) VALUES (10, 1), (20, 2)')
    await _assert_identical_ctid_across_partitions(connection, schema, dense_table)


async def _verify_reclaim_legacy_code_two_partitions(database: Database, schema: str) -> None:
    from process.ptg_parts.ptg2_code_dict_backfill import _reclaim_legacy_code_batch

    async with database.acquire() as connection:
        await connection.status(f"CREATE TABLE IF NOT EXISTS {schema}.ptg2_snapshot_code_scope (snapshot_key bigint)")
        await connection.status(f"INSERT INTO {schema}.ptg2_snapshot_code_scope (snapshot_key) VALUES (10)")
        await _make_two_partition_dense_table(connection, schema, "ptg2_v3_code", "code_key bigint NOT NULL")
        await connection.status(f"INSERT INTO {schema}.ptg2_v3_code (snapshot_key, code_key) VALUES (10, 1), (20, 2)")
        await _assert_identical_ctid_across_partitions(connection, schema, "ptg2_v3_code")
    assert (
        await _reclaim_legacy_code_batch(
            database, quoted_schema=schema, snapshot_key=10, batch_rows=10, lock_timeout_ms=500
        )
        == 1
    )
    async with database.acquire() as connection:
        assert await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_code WHERE snapshot_key = 10") == 0
        assert await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_code WHERE snapshot_key = 20") == 1


@pytest.mark.asyncio
async def test_real_postgres_partitioned_dense_gc_preserves_other_partition_same_ctid():
    """Partitioned dense GC matches (snapshot_key, tableoid, ctid) so identical ctid in another partition survives."""
    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_part_ctid_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    dense_table = shared_gc.PTG2_V3_DENSE_LAYOUT_TABLES[0]
    await database.connect()
    try:
        async with database.acquire() as connection:
            await _setup_two_partition_gc_schema(connection, schema, dense_table)
            context = shared_gc._owned_v4_abandonment_context(
                schema_name=schema_name,
                snapshot_key=10,
                build_token="tok-10",
                grace_seconds=60,
                options=shared_gc.PTG2V4AbandonmentOptions(batch_rows=10),
            )
            assert (
                await shared_gc._delete_owned_v4_dense_batch(connection, context=context, table_name=dense_table) == 1
            )
            assert (
                await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 10') == 0
            )
            assert (
                await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 20') == 1
            )

            await connection.status(f'TRUNCATE TABLE {schema}."{dense_table}_p10"')
            await connection.status(f'INSERT INTO {schema}."{dense_table}" (snapshot_key, code_key) VALUES (10, 1)')
            await connection.status(
                f"UPDATE {schema}.ptg2_v3_snapshot_layout SET state = 'sealed' WHERE snapshot_key = 10"
            )
            await _assert_identical_ctid_across_partitions(connection, schema, dense_table)
            stats = await shared_gc._release_layouts_ready(
                connection,
                schema_name=schema_name,
                building_max_age_seconds=21600,
                grace_seconds=60,
                max_layouts=1,
                layout_keys=(10,),
                dense_batch_rows=10,
            )
            assert stats.logical_layout_count == 1
            assert (
                await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 10') == 0
            )
            assert (
                await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 20') == 1
            )
        await _verify_reclaim_legacy_code_two_partitions(database, schema)
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


async def _make_code_key_partitioned_table(connection, schema: str, table_name: str) -> None:
    await connection.status(f'DROP TABLE IF EXISTS {schema}."{table_name}"')
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}" (snapshot_key bigint NOT NULL, code_key bigint NOT NULL) '
        "PARTITION BY LIST (code_key)"
    )
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}_c1" PARTITION OF {schema}."{table_name}" FOR VALUES IN (1)'
    )
    await connection.status(
        f'CREATE TABLE {schema}."{table_name}_c2" PARTITION OF {schema}."{table_name}" FOR VALUES IN (2)'
    )


async def _assert_same_snapshot_tableoid_batch_one(
    database: Database, schema_name: str, schema: str, dense_table: str
) -> None:
    from process.ptg_parts.ptg2_code_dict_backfill import _reclaim_legacy_code_batch

    async with database.acquire() as connection:
        await _setup_two_partition_gc_schema(connection, schema, dense_table)
        await _make_code_key_partitioned_table(connection, schema, dense_table)
        await connection.status(
            f'INSERT INTO {schema}."{dense_table}" (snapshot_key, code_key) VALUES (10, 1), (10, 2)'
        )
        context = shared_gc._owned_v4_abandonment_context(
            schema_name=schema_name,
            snapshot_key=10,
            build_token="tok-10",
            grace_seconds=60,
            options=shared_gc.PTG2V4AbandonmentOptions(batch_rows=1),
        )
        assert await shared_gc._delete_owned_v4_dense_batch(connection, context=context, table_name=dense_table) == 1
        assert await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 10') == 1
        await connection.status(f"CREATE TABLE IF NOT EXISTS {schema}.ptg2_snapshot_code_scope (snapshot_key bigint)")
        await connection.status(f"INSERT INTO {schema}.ptg2_snapshot_code_scope (snapshot_key) VALUES (10)")
        await _make_code_key_partitioned_table(connection, schema, "ptg2_v3_code")
        await connection.status(f"INSERT INTO {schema}.ptg2_v3_code (snapshot_key, code_key) VALUES (10, 1), (10, 2)")
    assert (
        await _reclaim_legacy_code_batch(
            database, quoted_schema=schema, snapshot_key=10, batch_rows=1, lock_timeout_ms=500
        )
        == 1
    )
    async with database.acquire() as connection:
        assert await connection.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_code WHERE snapshot_key = 10") == 1
        await connection.status(f"DROP TABLE IF EXISTS {schema}.ptg2_snapshot_code_scope")


@pytest.mark.asyncio
async def test_real_postgres_same_snapshot_tableoid_and_skip_locked():
    """Same snapshot across two partitions respects batch=1 via tableoid, and SKIP LOCKED preserves locked layout."""
    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database, locker_db = Database(), Database()
    schema_name = f"ptg2_part_oid_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    dense_table = shared_gc.PTG2_V3_DENSE_LAYOUT_TABLES[0]
    await database.connect()
    await locker_db.connect()
    try:
        await _assert_same_snapshot_tableoid_batch_one(database, schema_name, schema, dense_table)
        async with database.acquire() as connection:
            await _make_two_partition_dense_table(connection, schema, dense_table, "code_key bigint DEFAULT 1")
            await connection.status(
                f'INSERT INTO {schema}."{dense_table}" (snapshot_key, code_key) VALUES (10, 1), (20, 2)'
            )
            await connection.status(
                f"UPDATE {schema}.ptg2_v3_snapshot_layout SET state = 'sealed' WHERE snapshot_key = 10"
            )
        async with locker_db.acquire() as locker:
            await locker.all(f'SELECT 1 FROM {schema}."{dense_table}" WHERE snapshot_key = 20 FOR UPDATE')
            async with database.acquire() as connection:
                stats = await shared_gc._release_layouts_ready(
                    connection,
                    schema_name=schema_name,
                    building_max_age_seconds=21600,
                    grace_seconds=60,
                    max_layouts=2,
                    layout_keys=(10, 20),
                    dense_batch_rows=10,
                )
                assert stats.logical_layout_count == 1
        async with database.acquire() as connection:
            assert (
                await connection.scalar(
                    f"SELECT count(*) FROM {schema}.ptg2_v3_snapshot_layout WHERE snapshot_key = 10"
                )
                == 0
            )
            assert (
                await connection.scalar(
                    f"SELECT count(*) FROM {schema}.ptg2_v3_snapshot_layout WHERE snapshot_key = 20"
                )
                == 1
            )
            assert (
                await connection.scalar(f'SELECT count(*) FROM {schema}."{dense_table}" WHERE snapshot_key = 20') == 1
            )
    finally:
        await locker_db.disconnect()
        await _drop_test_schema_and_disconnect(database, schema)

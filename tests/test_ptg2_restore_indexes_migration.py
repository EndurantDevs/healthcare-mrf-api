# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for restoring ptg2_v3_code_global_id_key and ptg2_v3_graph_owner_lookup_idx."""

from __future__ import annotations

import importlib.util
import os
import uuid
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from alembic.config import Config
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

ROOT = Path(__file__).resolve().parents[1]
RESTORE_MIGRATION_PATH = (
    ROOT / "alembic" / "versions" / "20261216220000_restore_ptg_code_uniqueness_and_graph_lookup.py"
)


def _load_migration(module_name: str = "ptg_restore_indexes_migration") -> Any:
    """Load the restoration Alembic revision directly from disk."""
    spec = importlib.util.spec_from_file_location(module_name, RESTORE_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def _async_postgres_url() -> str | None:
    """Return an asyncpg SQLAlchemy URL when a local test PostgreSQL instance is configured."""
    raw_url = (
        os.getenv("TEST_POSTGRES_URL")
        or os.getenv("HLTHPRT_TEST_POSTGRES_URL")
        or os.getenv("NETWORK_REGISTRY_TEST_DSN")
    )
    if not raw_url:
        return None
    if raw_url.startswith("postgresql://"):
        return raw_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    if raw_url.startswith("postgres://"):
        return raw_url.replace("postgres://", "postgresql+asyncpg://", 1)
    return raw_url


def _run_upgrade_sync(connection: Any, migration_module: Any) -> None:
    """Execute the revision upgrade() inside an Alembic MigrationContext."""
    context = MigrationContext.configure(connection=connection)
    with Operations.context(context), context.begin_transaction():
        migration_module.upgrade()


def _run_downgrade_sync(connection: Any, migration_module: Any) -> None:
    """Execute the revision downgrade() inside an Alembic MigrationContext."""
    context = MigrationContext.configure(connection=connection)
    with Operations.context(context), context.begin_transaction():
        migration_module.downgrade()


def _create_drifted_tables_sql(schema_name: str) -> tuple[str, ...]:
    """Create ptg2_v3_graph_owner and ptg2_v3_code missing the two dropped objects."""
    return (
        f"""
        CREATE TABLE "{schema_name}"."ptg2_v3_graph_owner" (
            snapshot_key bigint NOT NULL,
            direction smallint NOT NULL,
            owner_key bigint NOT NULL,
            first_chunk integer NOT NULL,
            member_offset integer NOT NULL,
            member_count bigint NOT NULL,
            CONSTRAINT "ptg2_v3_graph_owner_pkey" PRIMARY KEY (snapshot_key, direction, owner_key)
        )
        """,
        f"""
        CREATE TABLE "{schema_name}"."ptg2_v3_code" (
            snapshot_key bigint NOT NULL,
            code_key integer NOT NULL,
            code_global_id_128 bytea NOT NULL,
            coverage_scope_id bytea NOT NULL,
            reported_code_system text,
            reported_code text,
            negotiation_arrangement text,
            billing_code_type_version text,
            source_name text,
            source_description text,
            rate_count bigint NOT NULL,
            CONSTRAINT "ptg2_v3_code_pkey" PRIMARY KEY (snapshot_key, code_key),
            CONSTRAINT "ptg2_v3_code_global_id_check" CHECK (octet_length(code_global_id_128) = 16),
            CONSTRAINT "ptg2_v3_code_coverage_scope_id_check" CHECK (octet_length(coverage_scope_id) = 32),
            CONSTRAINT "ptg2_v3_code_rate_count_check" CHECK (rate_count >= 0),
            CONSTRAINT "ptg2_v3_code_code_key_check" CHECK (code_key >= 0)
        )
        """,
    )


async def _assert_restored_objects(engine: Any, migration: Any, schema_name: str) -> None:
    """Verify the restored covering graph index and unique code constraint metadata."""
    async with engine.connect() as conn:
        graph_meta = await conn.run_sync(
            migration._load_index_metadata,
            schema_name,
            "ptg2_v3_graph_owner_lookup_idx",
        )
        assert graph_meta is not None
        assert graph_meta.is_valid is True
        assert graph_meta.is_unique is False
        assert graph_meta.key_columns == ("snapshot_key", "direction", "owner_key")
        assert graph_meta.include_columns == ("first_chunk", "member_offset", "member_count")

        code_con = await conn.run_sync(
            migration._load_constraint_metadata,
            schema_name,
            "ptg2_v3_code",
            "ptg2_v3_code_global_id_key",
        )
        assert code_con is not None
        assert code_con.contype == "u"
        assert code_con.is_validated is True
        assert code_con.index_valid is True
        assert code_con.columns == ("snapshot_key", "code_global_id_128")


async def _assert_code_uniqueness_enforced(engine: Any, schema_name: str) -> None:
    """Verify duplicate global IDs fail within one snapshot and succeed across snapshots."""
    async with engine.begin() as conn:
        insert_sql = f"""
            INSERT INTO "{schema_name}"."ptg2_v3_code"
                (snapshot_key, code_key, code_global_id_128, coverage_scope_id, rate_count)
            VALUES ($1, $2, decode(repeat('ab', 16), 'hex'), decode(repeat('cd', 32), 'hex'), 1)
        """
        await conn.exec_driver_sql(insert_sql, (1, 10))
        await conn.exec_driver_sql(insert_sql, (2, 10))
        with pytest.raises(IntegrityError) as violation:
            async with conn.begin_nested():
                await conn.exec_driver_sql(insert_sql, (1, 11))
        assert violation.value.orig.sqlstate == "23505"
        assert violation.value.orig.__cause__.constraint_name == "ptg2_v3_code_global_id_key"


async def _seed_invalid_code_index(engine: Any, migration: Any, schema_name: str) -> None:
    """Create an invalid concurrent unique index and then remove the conflicting duplicate row."""
    async with engine.begin() as conn:
        await conn.exec_driver_sql(
            f'ALTER TABLE "{schema_name}"."ptg2_v3_code" DROP CONSTRAINT "ptg2_v3_code_global_id_key"'
        )
        await conn.exec_driver_sql(
            f"""
            INSERT INTO "{schema_name}"."ptg2_v3_code"
                (snapshot_key, code_key, code_global_id_128, coverage_scope_id, rate_count)
            VALUES
                (5, 1, decode(repeat('11', 16), 'hex'), decode(repeat('22', 32), 'hex'), 1),
                (5, 2, decode(repeat('11', 16), 'hex'), decode(repeat('22', 32), 'hex'), 1)
            """
        )

    async with engine.connect() as conn:
        autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
        with pytest.raises(IntegrityError):
            await autocommit_conn.exec_driver_sql(
                f'CREATE UNIQUE INDEX CONCURRENTLY "ptg2_v3_code_global_id_key" '
                f'ON "{schema_name}"."ptg2_v3_code" (snapshot_key, code_global_id_128)'
            )

    async with engine.begin() as conn:
        invalid_meta = await conn.run_sync(
            migration._load_index_metadata,
            schema_name,
            "ptg2_v3_code_global_id_key",
        )
        assert invalid_meta is not None and invalid_meta.is_valid is False
        await conn.exec_driver_sql(
            f'DELETE FROM "{schema_name}"."ptg2_v3_code" WHERE snapshot_key = 5 AND code_key = 2'
        )


def test_restore_migration_is_single_alembic_head() -> None:
    """Confirm the restoration migration sits directly beneath the sole Alembic head revision."""
    script_dir = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
    migration = _load_migration("ptg_restore_head_check")
    assert migration.revision == "20261216220000_restore_ptg_code_uniqueness_and_graph_lookup"
    assert script_dir.get_heads() == ["20261219120000_provider_quality_v50_episodes_and_affiliations"]
    assert (
        script_dir.get_revision("20261217120000_replay_address_canon_v9_and_evidence_match_v2").down_revision
        == "20261217130000_hospital_pricing_analytics_summary"
    )
    assert (
        script_dir.get_revision("20261217130000_hospital_pricing_analytics_summary").down_revision
        == "20261217120000_provider_quality_v31_calibration_and_partial_idx"
    )
    assert (
        script_dir.get_revision("20261217120000_provider_quality_v31_calibration_and_partial_idx").down_revision
        == "20261216230000_provider_quality_v3_inputs"
    )
    assert script_dir.get_revision("20261216230000_provider_quality_v3_inputs").down_revision == migration.revision


def test_schema_validation_rejects_mismatch_and_unsafe_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject mismatched schema env vars and unsafe SQL identifiers."""
    migration = _load_migration("ptg_restore_schema_validation")
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setenv("DB_SCHEMA", "other")
    with pytest.raises(RuntimeError, match="must match"):
        migration._schema()

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "bad-schema;")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    with pytest.raises(ValueError, match="Unsafe schema identifier"):
        migration._schema()


def test_offline_sql_emits_share_indexes_and_lock_bounded_attach(monkeypatch: pytest.MonkeyPatch) -> None:
    """Emit catalog validation, bounded build timeouts, SHARE index builds, and lock-bounded attach."""
    migration = _load_migration("ptg_restore_offline")
    emitted_statements: list[str] = []

    class _FakeOfflineOp:
        @staticmethod
        def get_context() -> SimpleNamespace:
            return SimpleNamespace(as_sql=True, autocommit_block=nullcontext)

        @staticmethod
        def execute(statement: str) -> None:
            emitted_statements.append(statement)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "ptg_offline_restore")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration, "op", _FakeOfflineOp)

    migration.upgrade()
    joined = "\n".join(emitted_statements)
    assert "ptg_restore.prev_lock_timeout" in joined
    assert "set_config('lock_timeout', '200ms', false)" in joined
    assert "set_config('statement_timeout', '0', false)" in joined
    assert "ARRAY['snapshot_key', 'code_global_id_128']" in joined
    assert 'CREATE INDEX IF NOT EXISTS "ptg2_v3_graph_owner_lookup_idx"' in joined
    assert "INCLUDE (first_chunk, member_offset, member_count)" in joined
    assert 'CREATE UNIQUE INDEX IF NOT EXISTS "ptg2_v3_code_global_id_key"' in joined
    assert "set_config('lock_timeout', '200ms', true)" in joined
    assert (
        'ALTER TABLE ONLY "ptg_offline_restore"."ptg2_v3_code" '
        'ADD CONSTRAINT "ptg2_v3_code_global_id_key" UNIQUE USING INDEX "ptg2_v3_code_global_id_key"' in joined
    )

    assert "is missing after DDL" not in emitted_statements[0]
    assert (
        "Expected index ptg2_v3_graph_owner_lookup_idx on ptg2_v3_graph_owner is missing after DDL"
        in emitted_statements[-1]
    )
    assert "Expected constraint ptg2_v3_code.ptg2_v3_code_global_id_key is missing after DDL" in emitted_statements[-1]

    emitted_statements.clear()
    migration.downgrade()
    assert emitted_statements == []


class _SimulatedLockTimeoutError(RuntimeError):
    pgcode = "55P03"


def test_short_lock_tx_retries_and_fails_closed_on_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry bounded lock timeouts during catalog attachment and fail closed when exhausted."""
    migration = _load_migration("ptg_restore_lock_retry")
    counts_by_action = {"attempts": 0, "rollbacks": 0}

    class _FakeBind:
        def exec_driver_sql(self, statement: str) -> None:
            if statement == "ROLLBACK":
                counts_by_action["rollbacks"] += 1
                return
            if statement.startswith("ALTER TABLE"):
                counts_by_action["attempts"] += 1
                raise _SimulatedLockTimeoutError("canceling statement due to lock timeout")

    monkeypatch.setattr(migration, "_MAX_LOCK_RETRIES", 2)
    monkeypatch.setattr(migration.time, "sleep", lambda _delay: None)
    monkeypatch.setattr(
        migration,
        "op",
        SimpleNamespace(get_context=lambda: SimpleNamespace(autocommit_block=nullcontext)),
    )

    is_committed = migration._is_short_lock_tx_committed(
        _FakeBind(),
        'ALTER TABLE ONLY "mrf"."ptg2_v3_code" ADD CONSTRAINT x',
    )
    assert is_committed is False
    assert counts_by_action == {"attempts": 3, "rollbacks": 3}


@pytest.mark.asyncio
async def test_postgres_restore_migration_recovers_missing_objects_and_preserves_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restore both dropped objects idempotently while preserving session timeouts and non-destructive downgrade."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_postgres")
    schema_name = f"ptg_restore_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)

        async with engine.connect() as conn:
            await conn.exec_driver_sql("SET lock_timeout = '2s'")
            await conn.exec_driver_sql("SET statement_timeout = '600s'")
            has_tx_timeout = bool(
                await conn.scalar(
                    text("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'transaction_timeout')")
                )
            )
            if has_tx_timeout:
                await conn.exec_driver_sql("SET transaction_timeout = '900s'")
            await conn.commit()

            await conn.run_sync(_run_upgrade_sync, migration)
            await conn.run_sync(_run_upgrade_sync, migration)

            assert await conn.scalar(text("SELECT current_setting('lock_timeout')")) == "2s"
            assert await conn.scalar(text("SELECT current_setting('statement_timeout')")) == "10min"
            if has_tx_timeout:
                assert await conn.scalar(text("SELECT current_setting('transaction_timeout')")) == "15min"

        await _assert_restored_objects(engine, migration, schema_name)
        await _assert_code_uniqueness_enforced(engine, schema_name)

        async with engine.connect() as conn:
            await conn.run_sync(_run_downgrade_sync, migration)
        await _assert_restored_objects(engine, migration, schema_name)
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


@pytest.mark.asyncio
async def test_postgres_restore_migration_attaches_orphan_and_rebuilds_invalid_index(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Attach a pre-existing valid unique index and rebuild an invalid concurrent unique index."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_postgres_recovery")
    schema_name = f"ptg_restore_rec_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)
            await conn.exec_driver_sql(
                f'CREATE UNIQUE INDEX "ptg2_v3_code_global_id_key" '
                f'ON "{schema_name}"."ptg2_v3_code" (snapshot_key, code_global_id_128)'
            )

        async with engine.connect() as conn:
            await conn.run_sync(_run_upgrade_sync, migration)
        await _assert_restored_objects(engine, migration, schema_name)

        await _seed_invalid_code_index(engine, migration, schema_name)
        async with engine.connect() as conn:
            await conn.run_sync(_run_upgrade_sync, migration)
        await _assert_restored_objects(engine, migration, schema_name)
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


@pytest.mark.asyncio
async def test_postgres_restore_migration_skips_empty_schema_and_rejects_mismatched_index(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip missing tables cleanly and fail closed when an existing valid index lacks required columns."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_postgres_edges")
    schema_name = f"ptg_restore_edge_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')

        async with engine.connect() as conn:
            await conn.run_sync(_run_upgrade_sync, migration)

        async with engine.begin() as conn:
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)
            await conn.exec_driver_sql(
                f'CREATE INDEX "ptg2_v3_graph_owner_lookup_idx" '
                f'ON "{schema_name}"."ptg2_v3_graph_owner" (snapshot_key, direction, owner_key)'
            )

        async with engine.connect() as conn:
            with pytest.raises(RuntimeError, match="does not match expected schema definition"):
                await conn.run_sync(_run_upgrade_sync, migration)
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


def _render_offline_statements(migration: Any, schema_name: str, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Capture the exact SQL statements emitted by upgrade() in Alembic offline mode."""
    emitted_statements: list[str] = []

    class _FakeOfflineOp:
        @staticmethod
        def get_context() -> SimpleNamespace:
            return SimpleNamespace(as_sql=True, autocommit_block=nullcontext)

        @staticmethod
        def execute(statement: str) -> None:
            emitted_statements.append(statement)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration, "op", _FakeOfflineOp)
    migration.upgrade()
    return emitted_statements


@pytest.mark.asyncio
async def test_postgres_offline_sql_validates_objects_and_preserves_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute rendered offline SQL on PostgreSQL to verify guards, idempotency, and timeout restore."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_offline_pg")
    schema_name = f"ptg_restore_off_{uuid.uuid4().hex[:12]}"
    offline_statements = _render_offline_statements(migration, schema_name, monkeypatch)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)

        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await autocommit_conn.exec_driver_sql("SET lock_timeout = '3s'")
            await autocommit_conn.exec_driver_sql("SET statement_timeout = '300s'")
            for statement in (*offline_statements, *offline_statements):
                await autocommit_conn.exec_driver_sql(statement)
            assert await autocommit_conn.scalar(text("SELECT current_setting('lock_timeout')")) == "3s"
            assert await autocommit_conn.scalar(text("SELECT current_setting('statement_timeout')")) == "5min"

        await _assert_restored_objects(engine, migration, schema_name)

        async with engine.begin() as conn:
            await conn.exec_driver_sql(
                f'ALTER TABLE "{schema_name}"."ptg2_v3_code" DROP CONSTRAINT "ptg2_v3_code_global_id_key"'
            )
            await conn.exec_driver_sql(
                f'CREATE UNIQUE INDEX "ptg2_v3_code_global_id_key" '
                f'ON "{schema_name}"."ptg2_v3_code" (snapshot_key, code_key)'
            )

        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            with pytest.raises(Exception, match="does not match expected schema definition"):
                await autocommit_conn.exec_driver_sql(offline_statements[0])
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


@pytest.mark.asyncio
async def test_postgres_offline_sql_post_check_rejects_name_colliding_relation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail the post-DDL offline guard when a non-index relation blocks graph lookup index creation."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_offline_collision_pg")
    schema_name = f"ptg_restore_col_{uuid.uuid4().hex[:12]}"
    offline_statements = _render_offline_statements(migration, schema_name, monkeypatch)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)
            await conn.exec_driver_sql(
                f'CREATE VIEW "{schema_name}"."ptg2_v3_graph_owner_lookup_idx" AS SELECT 1 AS sentinel'
            )

        async with engine.connect() as conn:
            autocommit_conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            for statement in offline_statements[:-1]:
                await autocommit_conn.exec_driver_sql(statement)
            with pytest.raises(
                Exception,
                match="Expected index ptg2_v3_graph_owner_lookup_idx on ptg2_v3_graph_owner is missing after DDL",
            ):
                await autocommit_conn.exec_driver_sql(offline_statements[-1])
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


@pytest.mark.asyncio
async def test_postgres_restore_succeeds_under_unrelated_snapshot_and_active_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restore both objects under SHARE NOWAIT while an unrelated snapshot and graph reader stay open."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_snapshot_reader_pg")
    schema_name = f"ptg_restore_snap_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            await conn.exec_driver_sql(f'CREATE TABLE "{schema_name}"."unrelated_etl" (id integer)')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)

        async with engine.connect() as snap_conn, engine.connect() as reader_conn:
            snap_tx = await snap_conn.execution_options(isolation_level="REPEATABLE READ")
            await snap_tx.scalar(text(f'SELECT count(*) FROM "{schema_name}"."unrelated_etl"'))
            await reader_conn.scalar(text(f'SELECT count(*) FROM "{schema_name}"."ptg2_v3_graph_owner"'))

            async with engine.connect() as migrate_conn:
                await migrate_conn.run_sync(_run_upgrade_sync, migration)

            assert await reader_conn.scalar(text(f'SELECT count(*) FROM "{schema_name}"."ptg2_v3_graph_owner"')) == 0
            await reader_conn.rollback()
            await snap_tx.rollback()

        await _assert_restored_objects(engine, migration, schema_name)
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()


@pytest.mark.asyncio
async def test_postgres_share_build_fails_fast_when_writer_holds_row_exclusive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail closed without queuing when a concurrent writer holds ROW EXCLUSIVE on the target table."""
    pg_url = _async_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    migration = _load_migration("ptg_restore_writer_lock_pg")
    schema_name = f"ptg_restore_wlk_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration, "_MAX_LOCK_RETRIES", 1)
    monkeypatch.setattr(migration.time, "sleep", lambda _delay: None)
    engine = create_async_engine(pg_url)
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')
            for ddl in _create_drifted_tables_sql(schema_name):
                await conn.exec_driver_sql(ddl)

        async with engine.connect() as writer_conn:
            await writer_conn.exec_driver_sql(
                f'INSERT INTO "{schema_name}"."ptg2_v3_graph_owner" VALUES (1, 1, 1, 0, 0, 1)'
            )
            async with engine.connect() as migrate_conn:
                with pytest.raises(RuntimeError, match="Could not build .*ptg2_v3_graph_owner_lookup_idx"):
                    await migrate_conn.run_sync(_run_upgrade_sync, migration)
            await writer_conn.rollback()
    finally:
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await engine.dispose()

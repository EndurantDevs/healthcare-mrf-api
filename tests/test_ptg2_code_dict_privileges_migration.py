# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for propagating ptg2_v3_code grants to code dictionary tables."""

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
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from process.ptg_parts.ptg2_code_dict import has_snapshot_code_dict_scope

ROOT = Path(__file__).resolve().parents[1]
GRANT_MIGRATION_PATH = ROOT / "alembic" / "versions" / "20261215010000_grant_ptg_code_dict_privileges.py"
TABLE_MIGRATION_PATH = ROOT / "alembic" / "versions" / "20261210020000_ptg_code_dict_and_storage_external.py"


def _load_module(module_name: str, file_path: Path) -> Any:
    """Load an Alembic revision file by path for direct unit and integration testing."""
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None and spec.loader is not None
    loaded_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded_module)
    return loaded_module


def _async_postgres_url() -> str | None:
    """Return an asyncpg SQLAlchemy PostgreSQL URL when test Postgres is configured."""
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


def test_grant_migration_extends_single_alembic_head() -> None:
    """Verify the privilege migration is the single Alembic head revising the overlay revision."""
    script_dir = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
    assert script_dir.get_heads() == ["20261217120000_provider_quality_v31_calibration_and_partial_idx"]
    grant_migration = _load_module("ptg_code_dict_grants_migration", GRANT_MIGRATION_PATH)
    assert grant_migration.revision == "20261215010000_grant_ptg_code_dict_privileges"
    assert grant_migration.down_revision == "20261214140000_provider_directory_address_overlay_member_ids"


def test_build_grant_statements_separates_readers_and_writers() -> None:
    """Grant sequence privileges only to writers while preserving reader-only SELECT grants."""
    grant_migration = _load_module("ptg_code_dict_grants_statements", GRANT_MIGRATION_PATH)
    target_tables = ['"mrf"."ptg2_code_token"', '"mrf"."ptg2_code_dict"']
    identity_sequences = ['"mrf"."ptg2_code_token_code_token_id_seq"']
    reference_grants = [
        ("role_reader", "SELECT", False),
        ("role_writer", "SELECT", False),
        ("role_writer", "INSERT", False),
        ("role_writer", "UPDATE", False),
        ("role_admin", "SELECT", True),
    ]

    statements = grant_migration._build_grant_statements(target_tables, identity_sequences, reference_grants)

    assert statements == [
        'GRANT SELECT ON TABLE "mrf"."ptg2_code_token", "mrf"."ptg2_code_dict" TO "role_admin" WITH GRANT OPTION;',
        'GRANT SELECT ON TABLE "mrf"."ptg2_code_token", "mrf"."ptg2_code_dict" TO "role_reader";',
        'GRANT INSERT, SELECT, UPDATE ON TABLE "mrf"."ptg2_code_token", "mrf"."ptg2_code_dict" TO "role_writer";',
        'GRANT USAGE, SELECT ON SEQUENCE "mrf"."ptg2_code_token_code_token_id_seq" TO "role_writer";',
    ]


def test_offline_sql_mode_emits_bounded_privilege_sync_block(monkeypatch: pytest.MonkeyPatch) -> None:
    """Offline SQL rendering emits lock-bounded GRANT propagation without touching a live DB."""
    grant_migration = _load_module("ptg_code_dict_grants_offline", GRANT_MIGRATION_PATH)
    emitted_statements: list[str] = []

    class _FakeOfflineOp:
        @staticmethod
        def get_context() -> SimpleNamespace:
            return SimpleNamespace(as_sql=True)

        @staticmethod
        def execute(statement: str) -> None:
            emitted_statements.append(statement)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "ptg_offline_grants")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(grant_migration, "op", _FakeOfflineOp)

    grant_migration.upgrade()
    assert len(emitted_statements) == 1
    rendered_sql = emitted_statements[0]
    assert "previous_lock_timeout text := current_setting('lock_timeout');" in rendered_sql
    assert "PERFORM set_config('lock_timeout', '250ms', true);" in rendered_sql
    assert "PERFORM set_config('lock_timeout', previous_lock_timeout, true);" in rendered_sql
    assert (
        "UPPER(acl.privilege_type) IN ('DELETE', 'INSERT', 'REFERENCES', 'SELECT', 'TRIGGER', 'TRUNCATE', 'UPDATE')"
        in rendered_sql
    )
    assert "'ptg2_snapshot_code_scope'" in rendered_sql
    assert "pg_catalog.pg_get_serial_sequence" in rendered_sql
    assert "to_regclass(format('%I.%I', s_ns, s_tbl)) IS NOT NULL" in rendered_sql


class _SimulatedLockTimeoutError(RuntimeError):
    sqlstate = "55P03"


def test_short_lock_ddl_retries_transient_lock_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Transient 55P03 lock timeouts retry inside savepoints and restore the caller lock_timeout."""
    grant_migration = _load_module("ptg_code_dict_grants_retry", GRANT_MIGRATION_PATH)
    sleep_delays: list[float] = []
    timeout_settings: list[str] = []
    grant_attempts: list[int] = []

    class _FakeConnection:
        def begin_nested(self):
            return nullcontext()

        def scalar(self, _statement: Any) -> str:
            return "5s"

        def execute(self, statement: Any, params: dict[str, str] | None = None) -> None:
            sql_text = str(statement)
            if "set_config('lock_timeout'" in sql_text and params is not None:
                timeout_settings.append(params["timeout_value"])
            if sql_text.startswith("GRANT "):
                grant_attempts.append(1)
                if len(grant_attempts) < 3:
                    raise _SimulatedLockTimeoutError("canceling statement due to lock timeout")

    monkeypatch.setattr(grant_migration.time, "sleep", sleep_delays.append)
    grant_migration._execute_short_lock_ddl(_FakeConnection(), 'GRANT SELECT ON TABLE "mrf"."ptg2_code_dict" TO "r";')

    assert len(grant_attempts) == 3
    assert len(sleep_delays) == 2
    assert timeout_settings == ["250ms", "250ms", "250ms", "5s"]


async def _provision_isolated_code_dict_schema(
    engine: Any,
    table_migration: Any,
    schema_name: str,
    reader_role: str,
    writer_role: str,
) -> None:
    """Create disposable schema, reader/writer roles, reference table, and code dictionary tables."""
    async with engine.begin() as setup_conn:
        await setup_conn.execute(text(f'CREATE ROLE "{reader_role}" NOLOGIN'))
        await setup_conn.execute(text(f'CREATE ROLE "{writer_role}" NOLOGIN'))
        await setup_conn.execute(text(f'CREATE SCHEMA "{schema_name}"'))
        await setup_conn.execute(text(f'GRANT USAGE ON SCHEMA "{schema_name}" TO "{reader_role}", "{writer_role}"'))
        await setup_conn.execute(
            text(
                f'CREATE TABLE "{schema_name}"."ptg2_v3_code" ('
                "snapshot_key bigint NOT NULL, code_key integer NOT NULL, "
                "PRIMARY KEY (snapshot_key, code_key))"
            )
        )
        await setup_conn.execute(text(f'GRANT SELECT ON TABLE "{schema_name}"."ptg2_v3_code" TO "{reader_role}"'))
        await setup_conn.execute(
            text(f'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE "{schema_name}"."ptg2_v3_code" TO "{writer_role}"')
        )
        for create_stmt in table_migration._create_code_dict_tables_sql(schema_name):
            await setup_conn.execute(text(create_stmt))


async def _seed_code_dict_as_writer(engine: Any, schema_name: str, writer_role: str) -> None:
    """Insert one code dictionary snapshot as writer_role, exercising both identity sequences."""
    async with engine.begin() as writer_conn:
        await writer_conn.execute(text(f'SET LOCAL ROLE "{writer_role}"'))
        token_result = await writer_conn.execute(
            text(
                f'INSERT INTO "{schema_name}"."ptg2_code_token" (reported_code_system, reported_code) '
                "VALUES ('CPT', '99213') RETURNING code_token_id"
            )
        )
        token_id = token_result.scalar_one()
        dict_result = await writer_conn.execute(
            text(
                f'INSERT INTO "{schema_name}"."ptg2_code_dict" '
                "(content_sha256, code_token_id, reported_code_system, reported_code) "
                "VALUES (decode(repeat('ab', 32), 'hex'), :token_id, 'CPT', '99213') "
                "RETURNING code_dict_id"
            ),
            {"token_id": token_id},
        )
        dict_id = dict_result.scalar_one()
        await writer_conn.execute(
            text(
                f'INSERT INTO "{schema_name}"."ptg2_snapshot_code_scope" '
                "(snapshot_key, coverage_scope_id, code_count, serving_rate_count) "
                "VALUES (101, decode(repeat('cd', 32), 'hex'), 1, 5)"
            )
        )
        await writer_conn.execute(
            text(
                f'INSERT INTO "{schema_name}"."ptg2_snapshot_code_map" '
                "(snapshot_key, code_key, code_dict_id, rate_count, code_token_id) "
                "VALUES (101, 0, :dict_id, 5, :token_id)"
            ),
            {"dict_id": dict_id, "token_id": token_id},
        )


async def _verify_reader_select_only(
    session_factory: async_sessionmaker[AsyncSession],
    schema_name: str,
    reader_role: str,
) -> None:
    """Verify reader_role reads all four code dictionary tables and stays denied on writes."""
    async with session_factory() as reader_session:
        await reader_session.execute(text(f'SET LOCAL ROLE "{reader_role}"'))
        assert (
            await has_snapshot_code_dict_scope(
                reader_session,
                schema_name=schema_name,
                snapshot_key=101,
                expected_coverage_scope_id="cd" * 32,
                expected_code_count=1,
            )
            is True
        )
        assert (
            await has_snapshot_code_dict_scope(
                reader_session,
                schema_name=schema_name,
                snapshot_key=999,
            )
            is False
        )
        count_result = await reader_session.execute(
            text(
                f'SELECT map.rate_count FROM "{schema_name}"."ptg2_snapshot_code_map" AS map '
                f'JOIN "{schema_name}"."ptg2_snapshot_code_scope" AS scope ON scope.snapshot_key = map.snapshot_key '
                f'JOIN "{schema_name}"."ptg2_code_token" AS tok ON tok.code_token_id = map.code_token_id '
                f'JOIN "{schema_name}"."ptg2_code_dict" AS dict ON dict.code_dict_id = map.code_dict_id '
                "WHERE map.snapshot_key = 101"
            )
        )
        assert count_result.scalar_one() == 5
        with pytest.raises(ProgrammingError):
            await reader_session.execute(
                text(
                    f'INSERT INTO "{schema_name}"."ptg2_code_token" (reported_code_system, reported_code) '
                    "VALUES ('CPT', '99214')"
                )
            )


@pytest.mark.asyncio
async def test_grant_migration_propagates_reader_and_writer_privileges_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real PostgreSQL proof: reader gains SELECT-only access and writer gains DML plus sequence access."""
    postgres_url = _async_postgres_url()
    if not postgres_url:
        pytest.skip("TEST_POSTGRES_URL not configured")

    grant_migration = _load_module("ptg_code_dict_grants_pg", GRANT_MIGRATION_PATH)
    table_migration = _load_module("ptg_code_dict_tables_pg", TABLE_MIGRATION_PATH)
    suffix = uuid.uuid4().hex[:10]
    schema_name = f"ptg_code_grants_{suffix}"
    reader_role = f"ptg_reader_{suffix}"
    writer_role = f"ptg_writer_{suffix}"
    engine = create_async_engine(postgres_url, future=True)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    def _run_upgrade_and_downgrade(sync_conn: Any) -> None:
        mig_ctx = MigrationContext.configure(sync_conn)
        with Operations.context(mig_ctx):
            grant_migration.upgrade()
            grant_migration.upgrade()
            grant_migration.downgrade()

    try:
        await _provision_isolated_code_dict_schema(engine, table_migration, schema_name, reader_role, writer_role)
        async with engine.begin() as pre_check_conn:
            await pre_check_conn.execute(text(f'SET LOCAL ROLE "{reader_role}"'))
            with pytest.raises(ProgrammingError):
                await pre_check_conn.execute(text(f'SELECT 1 FROM "{schema_name}"."ptg2_snapshot_code_scope" LIMIT 1'))

        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
        monkeypatch.delenv("DB_SCHEMA", raising=False)
        async with engine.begin() as migrate_conn:
            await migrate_conn.execute(text("SET LOCAL lock_timeout = '5s'"))
            await migrate_conn.run_sync(_run_upgrade_and_downgrade)
            restored_timeout = (await migrate_conn.execute(text("SELECT current_setting('lock_timeout')"))).scalar_one()
            assert restored_timeout == "5s"

        await _seed_code_dict_as_writer(engine, schema_name, writer_role)
        await _verify_reader_select_only(session_factory, schema_name, reader_role)
    finally:
        async with engine.begin() as cleanup_conn:
            await cleanup_conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
            await cleanup_conn.execute(text(f'DROP ROLE IF EXISTS "{reader_role}"'))
            await cleanup_conn.execute(text(f'DROP ROLE IF EXISTS "{writer_role}"'))
        await engine.dispose()

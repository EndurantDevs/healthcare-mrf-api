# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL proof for the formulary_editions pointer migration."""

from __future__ import annotations

import datetime as dt
import secrets
import uuid
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from tests.formulary_fhir_twin_admission_pg_support import (
    database_url,
    drop_schema,
    load_migration,
    quoted,
    run_migration,
)

VERSIONS_DIR = Path(__file__).resolve().parents[1] / "alembic" / "versions"
MIGRATION_PATH = VERSIONS_DIR / "20261226120000_fhir_formulary_named_edition_pointer.py"
LEGACY_FOUNDATION_PATH = VERSIONS_DIR / "20260807110000_fhir_formulary_storage_foundation.py"


def _load_pointer_migration():
    return load_migration(MIGRATION_PATH, "formulary_named_edition_pointer_test")


def test_migration_revision_chain_is_linear():
    migration = _load_pointer_migration()
    assert migration.revision == "20261226120000_fhir_formulary_named_edition_pointer"
    assert migration.down_revision == "20261224010000_custom_import_edition_copy"
    assert migration.branch_labels is None
    assert migration.depends_on is None


async def _connect_raw(url, *, username: str | None = None, password: str | None = None):
    return await asyncpg.connect(
        user=username or url.username,
        password=password if username is not None else url.password,
        host=url.host,
        port=url.port,
        database=url.database,
    )


async def _cleanup_pointer_and_role(conn, catalog_schema: str, reader_role: str) -> None:
    await conn.execute('DROP SCHEMA IF EXISTS "formulary_editions" CASCADE')
    await conn.execute(f"DROP SCHEMA IF EXISTS {quoted(catalog_schema)} CASCADE")
    await conn.execute(f'DROP ROLE IF EXISTS "{reader_role}"')


async def _assert_zero_fks_triggers_functions(conn) -> None:
    fk_count = await conn.fetchval(
        "SELECT count(*) FROM pg_catalog.pg_constraint c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.connamespace "
        "WHERE n.nspname = 'formulary_editions' AND c.contype = 'f'"
    )
    trigger_count = await conn.fetchval(
        "SELECT count(*) FROM pg_catalog.pg_trigger t "
        "JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'formulary_editions' AND NOT t.tgisinternal"
    )
    function_count = await conn.fetchval(
        "SELECT count(*) FROM pg_catalog.pg_proc p "
        "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = 'formulary_editions'"
    )
    assert (fk_count, trigger_count, function_count) == (0, 0, 0)


async def _assert_check_constraints(conn, catalog_schema: str) -> None:
    now_utc = dt.datetime(2026, 12, 26, 12, 0, tzinfo=dt.UTC)
    valid_schema = "formulary_edition_" + "a" * 32
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "INSERT INTO formulary_editions.current_edition "
            "(catalog_schema, source_id, dataset_id, schema_name, generation, published_at) "
            "VALUES ($1, 'src-a', 'ffd_1', 'bad_schema', 1, $2)",
            catalog_schema,
            now_utc,
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "INSERT INTO formulary_editions.current_edition "
            "(catalog_schema, source_id, dataset_id, schema_name, generation, published_at) "
            "VALUES ($1, 'src-a', 'ffd_1', $2, 0, $3)",
            catalog_schema,
            valid_schema,
            now_utc,
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "INSERT INTO formulary_editions.current_edition "
            "(catalog_schema, source_id, dataset_id, schema_name, generation, published_at, previous_dataset_id) "
            "VALUES ($1, 'src-a', 'ffd_1', $2, 1, $3, 'ffd_0')",
            catalog_schema,
            valid_schema,
            now_utc,
        )
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "INSERT INTO formulary_editions.edition_build "
            "(schema_name, catalog_schema, source_id, dataset_id, run_id, status) "
            "VALUES ($1, $2, 'src-a', 'ffd_1', 'run-1', 'unknown')",
            valid_schema,
            catalog_schema,
        )


async def _assert_reader_privileges(url, reader_role: str, reader_password: str) -> None:
    reader_conn = await _connect_raw(url, username=reader_role, password=reader_password)
    try:
        entries = await reader_conn.fetch("SELECT * FROM formulary_editions.current_edition")
        assert entries == []
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader_conn.execute("SELECT * FROM formulary_editions.edition_build")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader_conn.execute(
                "INSERT INTO formulary_editions.current_edition "
                "(catalog_schema, source_id, dataset_id, schema_name, generation, published_at) "
                "VALUES ('mrf', 'src', 'ffd_1', $1, 1, now())",
                "formulary_edition_" + "b" * 32,
            )
    finally:
        await reader_conn.close()


@pytest.mark.asyncio
async def test_pointer_migration_upgrade_grants_checks_and_downgrade_fence(monkeypatch) -> None:
    """Verify additive DDL, zero FKs/triggers, reader grants, and downgrade safety fence."""
    url = database_url()
    suffix = uuid.uuid4().hex
    catalog_schema = f"fhir_twin_test_{suffix}"
    reader_role = f"fhir_reader_{suffix[:12]}"
    reader_password = f"pw_{secrets.token_hex(16)}"
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", reader_role)
    admin_conn = await _connect_raw(url)
    try:
        await _cleanup_pointer_and_role(admin_conn, catalog_schema, reader_role)
        await admin_conn.execute(
            f"CREATE ROLE \"{reader_role}\" LOGIN PASSWORD '{reader_password}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
        )
        await admin_conn.execute(f"CREATE SCHEMA {quoted(catalog_schema)}")
        legacy_migration = load_migration(LEGACY_FOUNDATION_PATH, f"legacy_found_{suffix}")
        await run_migration(engine, legacy_migration, "upgrade")
        await admin_conn.execute(f'GRANT USAGE ON SCHEMA {quoted(catalog_schema)} TO "{reader_role}"')
        await admin_conn.execute(
            f'GRANT SELECT ON TABLE {quoted(catalog_schema)}.fhir_formulary_current TO "{reader_role}"'
        )

        pointer_migration = _load_pointer_migration()
        await run_migration(engine, pointer_migration, "upgrade")
        await _assert_zero_fks_triggers_functions(admin_conn)
        await _assert_check_constraints(admin_conn, catalog_schema)
        await _assert_reader_privileges(url, reader_role, reader_password)

        now_utc = dt.datetime(2026, 12, 26, 12, 0, tzinfo=dt.UTC)
        await admin_conn.execute(
            "INSERT INTO formulary_editions.current_edition "
            "(catalog_schema, source_id, dataset_id, schema_name, generation, published_at) "
            "VALUES ($1, 'src-a', 'ffd_1', $2, 1, $3)",
            catalog_schema,
            "formulary_edition_" + "c" * 32,
            now_utc,
        )
        with pytest.raises(RuntimeError, match="formulary_editions_downgrade_blocked_active_current_edition"):
            await run_migration(engine, pointer_migration, "downgrade")

        await admin_conn.execute("DELETE FROM formulary_editions.current_edition")
        await run_migration(engine, pointer_migration, "downgrade")
        assert await admin_conn.fetchval("SELECT to_regclass('formulary_editions.current_edition')") is None
        await run_migration(engine, pointer_migration, "upgrade")
        assert await admin_conn.fetchval("SELECT to_regclass('formulary_editions.current_edition')") is not None
    finally:
        await _cleanup_pointer_and_role(admin_conn, catalog_schema, reader_role)
        await admin_conn.close()
        await drop_schema(engine, catalog_schema)
        await engine.dispose()

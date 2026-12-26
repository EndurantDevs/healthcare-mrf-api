# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL lock-contention proof for typed CMS NPD swap and schema drop retries."""

from __future__ import annotations

import asyncio
import json
import os
from uuid import uuid4

import asyncpg
import pytest

from process import cms_npd_typed_addresses as addresses
from process import cms_npd_typed_release as release_sql
from process.cms_npd_typed_schema import TABLE_STATEMENTS, release_schema_name

DSN_ENV = "HLTHPRT_CMS_NPD_TYPED_IMPORT_TEST_DSN"
pytestmark = [
    pytest.mark.skipif(not os.getenv(DSN_ENV), reason=f"{DSN_ENV} names a disposable PostgreSQL database"),
]


async def _connect():
    return await asyncpg.connect(os.environ[DSN_ENV])


async def _noop_resolve(_stage_table, _schema):
    return None


async def _seed_release_fixture(admin, control_schema, release_schema, release_id):
    await release_sql.ensure_release_table(admin, control_schema)
    await admin.execute(f'CREATE SCHEMA "{release_schema}"')
    async with admin.transaction():
        await admin.execute(f'SET LOCAL search_path TO "{release_schema}"')
        for statement in TABLE_STATEMENTS:
            await admin.execute(statement)
    await admin.execute(
        f"""INSERT INTO "{control_schema}".cms_npd_release
            (release_id, schema_name, status, generated_on, published_at, run_id, row_counts, unresolved_counts, files)
            VALUES ($1, $2, 'current', DATE '2026-01-01', now(), 'run-lock', '{{}}'::jsonb, '{{}}'::jsonb, '{{}}'::jsonb)""",
        release_id,
        release_schema,
    )


async def _insert_practitioner_address(admin, release_schema, npi, line1):
    await admin.execute(
        f'INSERT INTO "{release_schema}".practitioner (npi, active, npi_explicit) VALUES ($1, true, true)',
        npi,
    )
    await admin.execute(
        f"""INSERT INTO "{release_schema}".practitioner_address
            (npi, ord, use, type, line1, city, state, postal_code, country)
            VALUES ($1, 0, 'work', 'physical', $2, 'Exampleville', 'ZZ', '00001', 'US')""",
        npi,
        line1,
    )


@pytest.fixture
async def disposable_control(monkeypatch):
    control_schema = "cms_npd_lock_ctl_" + uuid4().hex[:12]
    release_id = uuid4().hex + uuid4().hex
    release_schema = release_schema_name(release_id)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", control_schema)
    monkeypatch.delenv("HLTHPRT_DB_READER_USER", raising=False)
    admin = await _connect()
    await admin.execute(f'CREATE SCHEMA "{control_schema}"')
    try:
        yield admin, control_schema, release_schema, release_id
    finally:
        await admin.execute(f'DROP SCHEMA IF EXISTS "{release_schema}" CASCADE')
        await admin.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
        await admin.close()


async def test_address_swap_does_not_block_concurrent_readers_and_succeeds_after_release(disposable_control):
    admin, control_schema, release_schema, release_id = disposable_control
    await _seed_release_fixture(admin, control_schema, release_schema, release_id)
    await _insert_practitioner_address(admin, release_schema, 1000000001, "10 Main St")

    initial_rows = await addresses.build(admin, control_schema, release_schema, release_id, resolve=_noop_resolve)
    assert initial_rows == 1

    await _insert_practitioner_address(admin, release_schema, 1000000002, "20 Oak Ave")

    reader_one = await _connect()
    reader_two = await _connect()
    writer = await _connect()
    try:
        async with reader_one.transaction(readonly=True):
            assert await reader_one.fetchval(f'SELECT count(*) FROM "{control_schema}".cms_npd_address') == 1
            swap_task = asyncio.create_task(
                addresses.build(
                    writer,
                    control_schema,
                    release_schema,
                    release_id,
                    resolve=_noop_resolve,
                    swap_max_attempts=30,
                    swap_retry_base=0.05,
                    swap_retry_max=0.1,
                )
            )
            await asyncio.sleep(0.45)
            assert not swap_task.done()

            # A second concurrent reader must still complete promptly while reader_one holds ACCESS SHARE.
            second_count = await asyncio.wait_for(
                reader_two.fetchval(f'SELECT count(*) FROM "{control_schema}".cms_npd_address'),
                timeout=1.0,
            )
            assert second_count == 1
            assert not swap_task.done()

        swapped_rows = await asyncio.wait_for(swap_task, timeout=5.0)
        assert swapped_rows == 2
        assert await admin.fetchval(f'SELECT count(*) FROM "{control_schema}".cms_npd_address') == 2
        assert await admin.fetchval(f'SELECT count(*) FROM "{control_schema}".cms_npd_address_old') == 1
        recorded = json.loads(
            await admin.fetchval(
                f'SELECT row_counts FROM "{control_schema}".cms_npd_release WHERE status = $1', "current"
            )
        )
        assert recorded[addresses.ROW_COUNT_KEY] == 2
    finally:
        await reader_one.close()
        await reader_two.close()
        await writer.close()


async def test_drop_schema_does_not_block_concurrent_readers_and_succeeds_after_release():
    schema = "cms_npd_" + uuid4().hex[:16]
    admin = await _connect()
    reader_one = await _connect()
    reader_two = await _connect()
    writer = await _connect()
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
        await admin.execute(f'CREATE TABLE "{schema}".probe (id integer PRIMARY KEY)')
        await admin.execute(f'INSERT INTO "{schema}".probe VALUES (1)')

        async with reader_one.transaction(readonly=True):
            assert await reader_one.fetchval(f'SELECT count(*) FROM "{schema}".probe') == 1
            drop_task = asyncio.create_task(
                release_sql.drop_schema(writer, schema, max_attempts=30, base_delay=0.05, max_delay=0.1)
            )
            await asyncio.sleep(0.45)
            assert not drop_task.done()

            second_count = await asyncio.wait_for(
                reader_two.fetchval(f'SELECT count(*) FROM "{schema}".probe'),
                timeout=1.0,
            )
            assert second_count == 1
            assert not drop_task.done()

        await asyncio.wait_for(drop_task, timeout=5.0)
        assert await admin.fetchval("SELECT to_regnamespace($1)", schema) is None
    finally:
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await reader_one.close()
        await reader_two.close()
        await writer.close()
        await admin.close()

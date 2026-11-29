# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Census ZCTA reference that nearby provider reads require in PostgreSQL fixtures."""

import re
from contextlib import asynccontextmanager

from sqlalchemy import text

# Every ZIP the nearby fixtures store; a fixture ZIP missing here is filtered out like a lockbox ZIP.
FIXTURE_ZCTA_ZIPS = (
    "00001",
    "00002",
    "07001",
    "10001",
    "10002",
    "12345",
    "25000",
    "48104",
    "48105",
    "48201",
    "60601",
    "60603",
    "60611",
    "89101",
    "90001",
    "90210",
    "94105",
)


def fixture_zcta5_sql(zip_codes=FIXTURE_ZCTA_ZIPS) -> tuple[str, ...]:
    """Return idempotent statements for a minimal, publicly readable ``tiger.zcta5``."""
    assert all(re.fullmatch(r"[0-9]{5}", zip_code) for zip_code in zip_codes)
    values = ", ".join(f"('{zip_code}')" for zip_code in zip_codes)
    return (
        'CREATE SCHEMA IF NOT EXISTS "tiger"',
        'CREATE TABLE IF NOT EXISTS "tiger".zcta5 (zcta5ce varchar(5) PRIMARY KEY)',
        # A real TIGER table (with statefp) keeps its own rows; only the minimal fixture table is seeded.
        f'INSERT INTO "tiger".zcta5 (zcta5ce) SELECT zip_code FROM (VALUES {values}) AS fixture(zip_code) '
        "WHERE NOT EXISTS (SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = 'tiger' AND table_name = 'zcta5' AND column_name = 'statefp') "
        "ON CONFLICT DO NOTHING",
        'GRANT USAGE ON SCHEMA "tiger" TO PUBLIC',
        'GRANT SELECT ON "tiger".zcta5 TO PUBLIC',
    )


async def create_nearby_references(executor) -> None:
    """Install PostGIS and the fixture ZCTA table inside a transaction that the caller rolls back."""
    for statement in ("CREATE EXTENSION IF NOT EXISTS postgis", *fixture_zcta5_sql()):
        await executor.execute(text(statement))


@asynccontextmanager
async def fixture_zcta5(target):
    """Hold the fixture ZCTA table on an asyncpg connection or engine; drop only what this created."""

    async def run(sql):
        if hasattr(target, "fetchval"):
            return await target.fetchval(sql)
        async with target.begin() as connection:
            result = await connection.execute(text(sql))
            return result.scalar() if result.returns_rows else None

    has_schema = await run("SELECT to_regnamespace('tiger') IS NOT NULL")
    has_table = await run("SELECT to_regclass('tiger.zcta5') IS NOT NULL")
    for statement in fixture_zcta5_sql():
        await run(statement)
    try:
        yield
    finally:
        if not has_table:
            await run('DROP TABLE IF EXISTS "tiger".zcta5')
        if not has_schema:
            await run('DROP SCHEMA IF EXISTS "tiger"')

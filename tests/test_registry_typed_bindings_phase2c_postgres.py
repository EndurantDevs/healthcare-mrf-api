# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused PostgreSQL tests for single-pass bindings consolidation and lazy temp PK creation."""

from uuid import UUID

import asyncpg
import pytest

from process import registry_typed_source_stage as typed_stage
from process.network_fhir_typed_contract import TypedFHIRGraphError
from process.network_fhir_typed_mapping import _MAPPING_DDL
from process.network_phase_transactions import commit_phase, phased_transaction
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn

pytestmark = pytest.mark.asyncio

_SOURCE_DDL = _MAPPING_DDL["bindings"].replace(",PRIMARY KEY(provider_system,provider_id,location_id)", "")


async def _has_primary_key(conn, relation: str) -> bool:
    """Return True when the given relation currently carries a primary key constraint."""
    return bool(
        await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
            relation,
        )
    )


async def _temp_binding_tables(conn) -> set[str]:
    """Return all typed_office_bindings temp tables visible in the current session."""
    table_rows = await conn.fetch(
        "SELECT c.relname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.oid = pg_my_temp_schema() AND c.relname LIKE 'typed_office_bindings_%'"
    )
    return {entry["relname"] for entry in table_rows}


async def test_bindings_skips_eager_pk_and_truncates_sources():
    """Single-pass UNION ALL consolidation deduplicates, preserves 64-char keys, and defers temp PK creation."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            await conn.execute(f"CREATE TEMP TABLE pg_temp.phase2c_b1 ({_SOURCE_DDL})")
            await conn.execute("CREATE TEMP TABLE pg_temp.phase2c_b2 (LIKE pg_temp.phase2c_b1)")
            loc_a, loc_b = UUID(int=201), UUID(int=202)
            key_64 = "k" * 64
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_b1 VALUES ('npi','1234567893',$1,$2,'npi','1234567893')", loc_a, key_64
            )
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_b2 VALUES "
                "('npi','1234567893',$1,$2,'npi','1234567893'),"
                "('npi','1245319599',$3,'lk_b','npi','1245319599')",
                loc_a,
                key_64,
                loc_b,
            )
            merged_name = await typed_stage._bindings(conn, ["pg_temp.phase2c_b1", "pg_temp.phase2c_b2"])
            merged_rel = f'pg_temp."{merged_name}"'
            stored_rows = await conn.fetch(
                f"SELECT provider_system,provider_id,location_id,location_key,entity_type,entity_id "
                f"FROM {merged_rel} ORDER BY provider_id"
            )
            assert [tuple(entry) for entry in stored_rows] == [
                ("npi", "1234567893", loc_a, key_64, "npi", "1234567893"),
                ("npi", "1245319599", loc_b, "lk_b", "npi", "1245319599"),
            ]
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_b1") == 0
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_b2") == 0
            assert await _has_primary_key(conn, merged_rel) is False
            await typed_stage.ensure_typed_office_bindings_pk(conn, merged_rel)
            assert await _has_primary_key(conn, merged_rel) is True
            await typed_stage.ensure_typed_office_bindings_pk(conn, merged_rel)
            assert await _has_primary_key(conn, merged_rel) is True
    finally:
        await conn.close()


async def test_bindings_rejects_overlong_location_key_without_truncation():
    """A 65-character location_key raises StringDataRightTruncationError instead of silently truncating."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            await conn.execute(f"CREATE TEMP TABLE pg_temp.phase2c_w1 ({_SOURCE_DDL})")
            await conn.execute("CREATE TEMP TABLE pg_temp.phase2c_w2 (LIKE pg_temp.phase2c_w1)")
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_w1 VALUES ('npi','1234567893',$1,$2,'npi','1234567893')",
                UUID(int=251),
                "x" * 65,
            )
            before_tables = await _temp_binding_tables(conn)
            with pytest.raises(asyncpg.StringDataRightTruncationError):
                await typed_stage._bindings(conn, ["pg_temp.phase2c_w1", "pg_temp.phase2c_w2"])
            assert await _temp_binding_tables(conn) == before_tables
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_w1") == 1
    finally:
        await conn.close()


async def test_bindings_single_source_defers_pk_and_truncates():
    """Single-table consolidation copies rows, truncates the source, and defers temp PK creation."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            await conn.execute(f"CREATE TEMP TABLE pg_temp.phase2c_single ({_SOURCE_DDL})")
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_single VALUES ('npi','1234567893',$1,'lk_1','npi','1234567893')",
                UUID(int=301),
            )
            merged_name = await typed_stage._bindings(conn, ["pg_temp.phase2c_single"])
            merged_rel = f'pg_temp."{merged_name}"'
            assert await conn.fetchval(f"SELECT count(*) FROM {merged_rel}") == 1
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_single") == 0
            assert await _has_primary_key(conn, merged_rel) is False
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("second_row",),
    [
        (("npi", "1234567893", UUID(int=401), "lk_conflict", "npi", "1234567893"),),
        (("npi", "1234567893", UUID(int=401), "lk_a", "org", "1234567893"),),
        (("npi", "1234567893", UUID(int=401), "lk_a", "npi", "9999999999"),),
    ],
)
async def test_bindings_collision_rolls_back_savepoint_and_preserves_sources(second_row):
    """Collisions on location_key, entity_type, or entity_id raise office_collision without leaking temp tables."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            await conn.execute(f"CREATE TEMP TABLE pg_temp.phase2c_c1 ({_SOURCE_DDL})")
            await conn.execute("CREATE TEMP TABLE pg_temp.phase2c_c2 (LIKE pg_temp.phase2c_c1)")
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_c1 VALUES ('npi','1234567893',$1,'lk_a','npi','1234567893')",
                UUID(int=401),
            )
            await conn.execute("INSERT INTO pg_temp.phase2c_c2 VALUES ($1,$2,$3,$4,$5,$6)", *second_row)
            before_tables = await _temp_binding_tables(conn)
            with pytest.raises(TypedFHIRGraphError, match="registry_fhir_typed_office_collision"):
                await typed_stage._bindings(conn, ["pg_temp.phase2c_c1", "pg_temp.phase2c_c2"])
            assert await _temp_binding_tables(conn) == before_tables
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_c1") == 1
            assert await conn.fetchval("SELECT count(*) FROM pg_temp.phase2c_c2") == 1
    finally:
        await conn.close()


async def test_bindings_collision_inside_phased_transaction_recovers_cleanly():
    """Unheld phased transactions still roll back the savepoint, restore settings, and allow retry."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with phased_transaction(conn):
            original_work_mem = await conn.fetchval("SHOW work_mem")
            await conn.execute(f"CREATE TEMP TABLE pg_temp.phase2c_p1 ({_SOURCE_DDL})")
            await conn.execute("CREATE TEMP TABLE pg_temp.phase2c_p2 (LIKE pg_temp.phase2c_p1)")
            loc_a = UUID(int=501)
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_p1 VALUES ('npi','1234567893',$1,'lk_a','npi','1234567893')", loc_a
            )
            await conn.execute(
                "INSERT INTO pg_temp.phase2c_p2 VALUES ('npi','1234567893',$1,'lk_other','npi','1234567893')", loc_a
            )
            before_tables = await _temp_binding_tables(conn)
            with pytest.raises(TypedFHIRGraphError, match="registry_fhir_typed_office_collision"):
                await typed_stage._bindings(conn, ["pg_temp.phase2c_p1", "pg_temp.phase2c_p2"])
            assert await _temp_binding_tables(conn) == before_tables
            assert await conn.fetchval("SHOW work_mem") == original_work_mem
            await commit_phase(conn)
            await conn.execute("UPDATE pg_temp.phase2c_p2 SET location_key = 'lk_a'")
            merged_name = await typed_stage._bindings(conn, ["pg_temp.phase2c_p1", "pg_temp.phase2c_p2"])
            assert await conn.fetchval(f'SELECT count(*) FROM pg_temp."{merged_name}"') == 1
    finally:
        await conn.close()

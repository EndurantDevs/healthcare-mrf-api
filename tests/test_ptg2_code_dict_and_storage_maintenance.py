# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for global ptg2_code_dict, STORAGE EXTERNAL, and non-blocking retention."""

from __future__ import annotations

import hashlib
import importlib.util
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api import plan_pricing_projection_source as projection_source
from api import ptg2_audit_occurrences as audit_occurrences
from api import ptg2_candidate_audit_codes as candidate_audit_codes
from api import ptg2_code_scope as code_scope
from api import ptg2_serving as serving
from api.ptg2_types import PTG2ServingTables
from db.connection import Database
from process.ptg_parts import ptg2_candidate_audit_plan_store as plan_store
from process.ptg_parts.ptg2_code_dict import (
    code_dict_content_sha256,
    code_dict_serving_relation_sql,
    natural_lean_code_global_id_128,
    publish_staged_codes_to_dict,
    resolve_code_storage_mode,
    row_to_dict,
    sql_code_dict_content_sha256,
)
from process.ptg_parts.ptg2_code_dict_backfill import (
    compact_eligible_snapshots_online,
    is_lock_not_available_error,
    rehydrate_legacy_v3_code_snapshot,
    run_with_lock_timeout_retry,
)
from process.ptg_parts.ptg2_shared_audit import persisted_audit_sample_digest
from process.ptg_parts.ptg2_storage_maintenance import run_ptg2_storage_maintenance

MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic"
    / "versions"
    / "20261210020000_ptg_code_dict_and_storage_external.py"
)


def _load_migration_module() -> Any:
    """Import the Alembic migration file dynamically for offline and online DDL checks."""

    spec = importlib.util.spec_from_file_location("ptg_code_dict_migration_test", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _test_postgres_url() -> str | None:
    """Return configured asyncpg test URL when running live PostgreSQL integration checks."""

    return os.getenv("TEST_POSTGRES_URL") or os.getenv("HLTHPRT_TEST_POSTGRES_URL")


def test_code_dict_sha256_null_safety() -> None:
    """Distinguish NULL from empty strings and preserve coverage_scope_id separation."""

    null_digest = code_dict_content_sha256(None, "99213", "ffs", None, "Visit", None)
    empty_digest = code_dict_content_sha256("", "99213", "ffs", "", "Visit", "")
    assert len(null_digest) == 32
    assert null_digest != empty_digest

    scope_first = bytes.fromhex("11" * 32)
    scope_second = bytes.fromhex("22" * 32)
    gid_first = natural_lean_code_global_id_128(
        scope_first, "CPT", "99213", "FFS", "2026", "Office visit", "Est patient"
    )
    gid_repeat = natural_lean_code_global_id_128(
        scope_first, "CPT", "99213", "FFS", "2026", "Office visit", "Est patient"
    )
    gid_second = natural_lean_code_global_id_128(
        scope_second, "CPT", "99213", "FFS", "2026", "Office visit", "Est patient"
    )
    assert len(gid_first) == 16
    assert gid_first == gid_repeat
    assert gid_first != gid_second


def test_resolve_code_storage_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accept only documented write modes and default to dual during rolling deployment."""

    monkeypatch.delenv("HLTHPRT_PTG2_CODE_STORAGE_MODE", raising=False)
    assert resolve_code_storage_mode() == "dual"
    monkeypatch.setenv("HLTHPRT_PTG2_CODE_STORAGE_MODE", "DICT_ONLY")
    assert resolve_code_storage_mode() == "dict_only"
    with pytest.raises(ValueError, match="HLTHPRT_PTG2_CODE_STORAGE_MODE"):
        resolve_code_storage_mode("invalid_mode")


def _make_serving_tables(snapshot_id: str, snapshot_key: int, *, uses_code_dict: bool) -> PTG2ServingTables:
    """Build a synthetic PTG2ServingTables descriptor for legacy or dictionary routing tests."""

    return PTG2ServingTables(
        snapshot_id=snapshot_id,
        arch_version="postgres_binary_v3",
        storage="manifest_snapshot",
        shared_snapshot_key=snapshot_key,
        storage_generation="shared_blocks_v4",
        cold_lookup_contract="ptg_v3_cold_v2",
        serving_table_layout="lean_provider_key_v1",
        shared_block_layout="packed_snapshot_maps_v4",
        source_count=1,
        uses_code_dict=uses_code_dict,
    )


def test_serving_relation_dual_routing() -> None:
    """Route legacy descriptors to ptg2_v3_code and dictionary descriptors to code_dict_serving_relation_sql."""

    legacy_tables = _make_serving_tables("snap-legacy", 11, uses_code_dict=False)
    dict_tables = _make_serving_tables("snap-dict", 12, uses_code_dict=True)
    assert serving._shared_v3_code_table(legacy_tables) == f"{serving.PTG2_SCHEMA}.ptg2_v3_code"
    dict_rel = serving._shared_v3_code_table(dict_tables)
    assert "ptg2_snapshot_code_map" in dict_rel
    assert "ptg2_code_token" in dict_rel
    assert "ptg2_code_dict" in dict_rel

    legacy_proj_stmt, _ = projection_source._binding_code_query(
        serving, legacy_tables, {"plan_id": "hpplan_test", "market_type": "group"}, 50
    )
    dict_proj_stmt, _ = projection_source._binding_code_query(
        serving, dict_tables, {"plan_id": "hpplan_test", "market_type": "group"}, 50
    )
    assert "ptg2_v3_code" in str(legacy_proj_stmt)
    assert "ptg2_snapshot_code_map" in str(dict_proj_stmt)

    cand_sql = candidate_audit_codes._code_query_sql(
        "", ["code_metadata.snapshot_key = :shared_snapshot_key"], dict_tables
    )
    assert "ptg2_snapshot_code_map" in cand_sql
    audit_sql = audit_occurrences._audit_page_sql(
        filter_market_type=True,
        payload_schema="mrf",
        code_relation=code_dict_serving_relation_sql("mrf"),
    )
    assert "ptg2_snapshot_code_map" in audit_sql


@pytest.mark.asyncio
async def test_lock_timeout_retry_on_55p03() -> None:
    """Retry transient 55P03 lock_not_available errors without retrying non-lock failures."""

    class FakeLockError(RuntimeError):
        sqlstate = "55P03"

    attempt_counts = [0]

    async def flaky_lock_op() -> str:
        attempt_counts[0] += 1
        if attempt_counts[0] < 3:
            raise FakeLockError("canceling statement due to lock timeout")
        return "committed"

    assert is_lock_not_available_error(FakeLockError("lock timeout"))
    outcome = await run_with_lock_timeout_retry(flaky_lock_op, max_retries=4, base_sleep_seconds=0.001)
    assert outcome == "committed"
    assert attempt_counts[0] == 3

    async def fatal_op() -> None:
        raise ValueError("semantic validation failed")

    with pytest.raises(ValueError, match="semantic validation failed"):
        await run_with_lock_timeout_retry(fatal_op, max_retries=3, base_sleep_seconds=0.001)


def test_migration_offline_concurrent_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    """Emit CONCURRENTLY index builds/drops and additive IF NOT EXISTS DDL in offline --sql mode."""

    migration = _load_migration_module()
    recorded_statements: list[str] = []

    class FakeContext:
        as_sql = True

        @contextmanager
        def autocommit_block(self):
            yield

    class FakeOp:
        @staticmethod
        def get_context() -> FakeContext:
            return FakeContext()

        @staticmethod
        def execute(stmt: str) -> None:
            recorded_statements.append(stmt)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "ptg_offline_test")
    monkeypatch.setattr(migration, "op", FakeOp)
    migration.upgrade()
    joined_upgrade = "\n".join(recorded_statements)
    assert 'CREATE TABLE IF NOT EXISTS "ptg_offline_test"."ptg2_code_dict"' in joined_upgrade
    assert 'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ptg2_snapshot_code_map_token_idx"' in joined_upgrade
    assert "ptg2_v3_graph_owner_lookup_idx" not in joined_upgrade
    assert "ptg2_v3_code_global_id_key" not in joined_upgrade

    recorded_statements.clear()
    migration.downgrade()
    joined_downgrade = "\n".join(recorded_statements)
    assert 'DROP INDEX CONCURRENTLY IF EXISTS "ptg_offline_test"."ptg2_snapshot_code_map_token_idx"' in joined_downgrade
    assert 'DROP TABLE IF EXISTS "ptg_offline_test"."ptg2_code_dict"' in joined_downgrade


def _core_snapshot_ddl_statements(schema_name: str) -> list[str]:
    """Build synthetic PTG snapshot, code, and graph-owner DDL statements for PostgreSQL tests."""

    raw_ddls = f"""
        CREATE TABLE "{schema_name}".ptg2_snapshot (snapshot_id varchar(96) PRIMARY KEY, status varchar(32) NOT NULL);
        CREATE TABLE "{schema_name}".ptg2_v3_snapshot_layout (
            snapshot_key bigint PRIMARY KEY, generation varchar(32) NOT NULL, state varchar(32) NOT NULL,
            build_token varchar(96), lease_until timestamptz, layout_manifest jsonb NOT NULL DEFAULT '{{}}'::jsonb
        );
        CREATE TABLE "{schema_name}".ptg2_v3_snapshot_binding (
            snapshot_id varchar(96) PRIMARY KEY, snapshot_key bigint NOT NULL
        );
        CREATE TABLE "{schema_name}".ptg2_v3_snapshot_scope (
            snapshot_id varchar(96) PRIMARY KEY, plan_id varchar(64) NOT NULL,
            plan_market_type varchar(32) NOT NULL, coverage_scope_id bytea NOT NULL
        );
        CREATE TABLE "{schema_name}".ptg2_v3_snapshot_plan_scope (
            snapshot_id varchar(96) NOT NULL, plan_id varchar(64) NOT NULL, plan_market_type varchar(32) NOT NULL,
            PRIMARY KEY (snapshot_id, plan_id, plan_market_type)
        );
        CREATE TABLE "{schema_name}".ptg2_v3_code (
            snapshot_key bigint NOT NULL, code_key integer NOT NULL, code_global_id_128 bytea NOT NULL,
            coverage_scope_id bytea NOT NULL, reported_code_system text, reported_code text,
            negotiation_arrangement text, billing_code_type_version text, source_name text,
            source_description text, rate_count bigint NOT NULL,
            CONSTRAINT ptg2_v3_code_pkey PRIMARY KEY (snapshot_key, code_key),
            CONSTRAINT ptg2_v3_code_global_id_key UNIQUE (snapshot_key, code_global_id_128)
        );
        CREATE TABLE "{schema_name}".ptg2_v3_graph_owner (
            snapshot_key bigint NOT NULL, direction smallint NOT NULL, owner_key bigint NOT NULL,
            first_chunk integer NOT NULL, member_offset integer NOT NULL, member_count bigint NOT NULL,
            CONSTRAINT ptg2_v3_graph_owner_pkey PRIMARY KEY (snapshot_key, direction, owner_key)
        );
        CREATE INDEX ptg2_v3_graph_owner_lookup_idx
            ON "{schema_name}".ptg2_v3_graph_owner (snapshot_key, direction, owner_key)
            INCLUDE (first_chunk, member_offset, member_count);
        CREATE INDEX ptg_history_index_999002 ON "{schema_name}".ptg2_v3_code (reported_code)
    """
    return [piece.strip() for piece in raw_ddls.split(";") if piece.strip()]


def _core_storage_ddl_statements(schema_name: str) -> list[str]:
    """Build synthetic PTG block, pin, audit, witness, and history-partition DDL statements."""

    raw_ddls = f"""
        CREATE TABLE "{schema_name}".ptg2_v3_block (
            block_hash bytea NOT NULL, payload bytea NOT NULL, PRIMARY KEY (block_hash)
        ) PARTITION BY HASH (block_hash);
        CREATE TABLE "{schema_name}".ptg2_v3_block_p00
            PARTITION OF "{schema_name}".ptg2_v3_block FOR VALUES WITH (MODULUS 2, REMAINDER 0);
        CREATE TABLE "{schema_name}".ptg2_v3_block_p01
            PARTITION OF "{schema_name}".ptg2_v3_block FOR VALUES WITH (MODULUS 2, REMAINDER 1);
        CREATE TABLE "{schema_name}".ptg2_v3_gc_candidate (
            block_hash bytea PRIMARY KEY, eligible_at timestamptz NOT NULL, queued_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE "{schema_name}".ptg2_block_build_pin (
            snapshot_key bigint NOT NULL, build_token varchar(96) NOT NULL, pin_token varchar(96) NOT NULL,
            block_hash bytea NOT NULL, lease_until timestamptz NOT NULL,
            PRIMARY KEY (snapshot_key, pin_token, block_hash)
        );
        CREATE TABLE "{schema_name}".ptg2_v3_audit_occurrence (
            snapshot_key bigint NOT NULL, occurrence_id bytea NOT NULL, code_key integer NOT NULL,
            provider_set_key integer NOT NULL, price_key integer NOT NULL, source_key integer NOT NULL,
            npi bigint NOT NULL, atom_ordinal integer NOT NULL, atom_key integer NOT NULL,
            PRIMARY KEY (snapshot_key, occurrence_id)
        );
        CREATE TABLE "{schema_name}".ptg2_v3_source_audit_witness (snapshot_key bigint PRIMARY KEY, payload bytea NOT NULL);
        CREATE TABLE "{schema_name}".ptg2_v3_source_audit_witness_part (
            snapshot_key bigint NOT NULL, part_number integer NOT NULL, payload bytea NOT NULL,
            PRIMARY KEY (snapshot_key, part_number)
        );
        CREATE TABLE "{schema_name}".ptg2_v4_npi_scope (
            snapshot_key bigint NOT NULL, npi_key integer NOT NULL, npi bigint NOT NULL,
            PRIMARY KEY (snapshot_key, npi_key)
        ) PARTITION BY LIST (snapshot_key);
        CREATE TABLE "{schema_name}".ptg2_v4_npi_scope_history (
            snapshot_key bigint NOT NULL, npi_key integer NOT NULL, npi bigint NOT NULL,
            PRIMARY KEY (snapshot_key, npi_key)
        );
        CREATE INDEX ptg_history_index_999001 ON "{schema_name}".ptg2_v4_npi_scope_history (npi);
        CREATE UNIQUE INDEX ptg_history_index_999003 ON "{schema_name}".ptg2_v4_npi_scope_history (npi_key, snapshot_key);
        CREATE INDEX ptgXhistoryXindexX999004 ON "{schema_name}".ptg2_v4_npi_scope_history (npi_key);
        ALTER TABLE "{schema_name}".ptg2_v4_npi_scope
            ATTACH PARTITION "{schema_name}".ptg2_v4_npi_scope_history FOR VALUES IN (901)
    """
    return [piece.strip() for piece in raw_ddls.split(";") if piece.strip()]


async def _setup_test_schema(test_db: Database, schema_name: str) -> None:
    """Create synthetic PTG tables and global code dictionary tables in an isolated test schema."""

    await test_db.execute_ddl(f'CREATE SCHEMA "{schema_name}"')
    for single_ddl in (*_core_snapshot_ddl_statements(schema_name), *_core_storage_ddl_statements(schema_name)):
        await test_db.execute_ddl(single_ddl)
    migration = _load_migration_module()
    for ddl_stmt in migration._create_code_dict_tables_sql(schema_name):
        await test_db.execute_ddl(ddl_stmt)
    await test_db.execute_ddl(
        f'CREATE INDEX "ptg2_snapshot_code_map_token_idx" '
        f'ON "{schema_name}"."ptg2_snapshot_code_map" (snapshot_key, code_token_id) '
        f"INCLUDE (code_key, code_dict_id, rate_count)"
    )


async def _verify_sql_digest_parity(test_db: Database) -> None:
    """Verify PostgreSQL sha256 expression matches code_dict_content_sha256 across NULL and text inputs."""

    for sample_tuple in (
        ("CPT", "99213", "ffs", "2026", "Office Visit", "Established patient 20-29 min"),
        (None, "0470", "", None, "DRG 470", None),
    ):
        observed_row = await test_db.first(
            f"SELECT {sql_code_dict_content_sha256('sample')} AS digest FROM (VALUES ("
            "CAST(:c0 AS text), CAST(:c1 AS text), CAST(:c2 AS text), "
            "CAST(:c3 AS text), CAST(:c4 AS text), CAST(:c5 AS text))) AS sample("
            "reported_code_system, reported_code, negotiation_arrangement, "
            "billing_code_type_version, source_name, source_description)",
            c0=sample_tuple[0],
            c1=sample_tuple[1],
            c2=sample_tuple[2],
            c3=sample_tuple[3],
            c4=sample_tuple[4],
            c5=sample_tuple[5],
        )
        assert bytes(row_to_dict(observed_row)["digest"]) == code_dict_content_sha256(*sample_tuple)


async def _seed_snapshot_headers(
    test_db: Database,
    schema_name: str,
    scope_first: bytes,
    scope_second: bytes,
) -> None:
    """Insert synthetic sealed snapshot, binding, and plan-scope headers for snapshots 101 and 102."""

    for snap_key, snap_id, plan_id, scope_bytes in (
        (101, "snap-101", "hpplan_101", scope_first),
        (102, "snap-102", "hpplan_102", scope_second),
    ):
        await test_db.status(f"INSERT INTO \"{schema_name}\".ptg2_snapshot VALUES (:sid, 'published')", sid=snap_id)
        await test_db.status(
            f'INSERT INTO "{schema_name}".ptg2_v3_snapshot_layout (snapshot_key, generation, state) '
            "VALUES (:skey, 'shared_blocks_v4', 'sealed')",
            skey=snap_key,
        )
        await test_db.status(
            f'INSERT INTO "{schema_name}".ptg2_v3_snapshot_binding VALUES (:sid, :skey)', sid=snap_id, skey=snap_key
        )
        await test_db.status(
            f"INSERT INTO \"{schema_name}\".ptg2_v3_snapshot_scope VALUES (:sid, :pid, 'group', :scope)",
            sid=snap_id,
            pid=plan_id,
            scope=scope_bytes,
        )
        await test_db.status(
            f"INSERT INTO \"{schema_name}\".ptg2_v3_snapshot_plan_scope VALUES (:sid, :pid, 'group')",
            sid=snap_id,
            pid=plan_id,
        )


_SHARED_TEST_CODE_TUPLES = (
    ("CPT", "99213", "ffs", "2026", "Office Visit Est", "Established outpatient visit", 15),
    ("CPT", "99214", "ffs", "2026", "Office Visit Detailed", "Detailed outpatient visit", 22),
    ("HCPCS", "J0129", "ffs", "2026", "Injection Abatacept", "10 mg injection", 8),
)


async def _seed_test_snapshots(test_db: Database, schema_name: str) -> None:
    """Seed one legacy snapshot (101) and one direct dict_only snapshot (102) sharing 3 billing codes."""

    scope_first = hashlib.sha256(b"scope-1").digest()
    scope_second = hashlib.sha256(b"scope-2").digest()
    await _seed_snapshot_headers(test_db, schema_name, scope_first, scope_second)
    for code_key, (sys_name, code_val, arr, ver, sname, sdesc, rcount) in enumerate(_SHARED_TEST_CODE_TUPLES):
        gid = natural_lean_code_global_id_128(scope_first, sys_name, code_val, arr, ver, sname, sdesc)
        await test_db.status(
            f'INSERT INTO "{schema_name}".ptg2_v3_code VALUES '
            "(101, :ck, :gid, :scope, :sys, :code, :arr, :ver, :sname, :sdesc, :rc)",
            ck=code_key,
            gid=gid,
            scope=scope_first,
            sys=sys_name,
            code=code_val,
            arr=arr,
            ver=ver,
            sname=sname,
            sdesc=sdesc,
            rc=rcount,
        )
    await test_db.execute_ddl(
        f'CREATE TABLE "{schema_name}".stage_102 AS SELECT code_key, reported_code_system, reported_code, '
        f"negotiation_arrangement, billing_code_type_version, source_name, source_description, rate_count "
        f'FROM "{schema_name}".ptg2_v3_code WHERE snapshot_key = 101'
    )
    async with test_db.transaction() as session:
        await publish_staged_codes_to_dict(
            session,
            schema_name=schema_name,
            stage_table_name="stage_102",
            snapshot_key=102,
            coverage_scope_id=scope_second,
            expected_code_count=3,
            expected_serving_rate_count=45,
            storage_mode="dict_only",
        )
    await test_db.execute_ddl(f'DROP TABLE "{schema_name}".stage_102')


async def _verify_compaction_and_serving(test_db: Database, schema_name: str) -> None:
    """Verify online compaction deduplication and exact query parity before and after compaction."""

    legacy_desc = _make_serving_tables("snap-101", 101, uses_code_dict=False)
    async with test_db.transaction() as session:
        legacy_rows = await code_scope.load_sealed_code_rows(
            session,
            legacy_desc,
            {"plan_id": "hpplan_101", "plan_market_type": "group", "code_system": "CPT", "code": "99213"},
        )
    compacted_outcomes = await compact_eligible_snapshots_online(
        schema_name=schema_name, executor=test_db, max_snapshots=5, batch_rows=2, reclaim_legacy_rows=True
    )
    assert len(compacted_outcomes) == 1
    assert compacted_outcomes[0].reclaimed_legacy_rows == 3

    legacy_cnt = row_to_dict(await test_db.first(f'SELECT COUNT(*) AS cnt FROM "{schema_name}".ptg2_v3_code'))
    dict_cnt = row_to_dict(await test_db.first(f'SELECT COUNT(*) AS cnt FROM "{schema_name}".ptg2_code_dict'))
    map_cnt = row_to_dict(await test_db.first(f'SELECT COUNT(*) AS cnt FROM "{schema_name}".ptg2_snapshot_code_map'))
    assert (int(legacy_cnt["cnt"]), int(dict_cnt["cnt"]), int(map_cnt["cnt"])) == (0, 3, 6)

    dict_desc = _make_serving_tables("snap-101", 101, uses_code_dict=True)
    async with test_db.transaction() as session:
        dict_rows = await code_scope.load_sealed_code_rows(
            session,
            dict_desc,
            {"plan_id": "hpplan_101", "plan_market_type": "group", "code_system": "CPT", "code": "99213"},
        )
        has_code = await serving._has_ptg2_table_plan_code(
            session,
            dict_desc,
            requested_plan="hpplan_101",
            requested_system="CPT",
            requested_code="99213",
            plan_market_type="group",
        )
    assert dict_rows == legacy_rows
    assert has_code is True


async def _verify_audit_and_rehydration(
    test_db: Database,
    schema_name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify persisted audit sample loading from ptg2_code_dict and lossless ptg2_v3_code rehydration."""

    occ_id = b"x" * 32
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_v3_audit_occurrence VALUES (101, :occ, 0, 1, 2, 0, 1234567890, 0, 3)',
        occ=occ_id,
    )
    sample_by_field = {
        "occurrence_id": occ_id,
        "code_key": 0,
        "provider_set_key": 1,
        "price_key": 2,
        "source_key": 0,
        "npi": 1234567890,
        "atom_ordinal": 0,
        "atom_key": 3,
    }
    monkeypatch.setattr(plan_store, "db", test_db)
    loaded_sample = await plan_store.load_persisted_audit_sample(
        schema_name=schema_name,
        snapshot_key=101,
        expected_metadata={
            "sample_count": 1,
            "sample_digest": persisted_audit_sample_digest([sample_by_field]),
            "source_count": 1,
        },
        uses_code_dict=True,
    )
    assert (loaded_sample.records[0].code_system, loaded_sample.records[0].code) == ("CPT", "99213")
    assert await rehydrate_legacy_v3_code_snapshot(snapshot_key=101, schema_name=schema_name, executor=test_db) == 3
    await _assert_rehydrated_code_rows(test_db, schema_name)


async def _assert_rehydrated_code_rows(test_db: Database, schema_name: str) -> None:
    """Verify every rehydrated legacy ptg2_v3_code row matches the seeded tuples and 128-bit digest."""

    scope_first = hashlib.sha256(b"scope-1").digest()
    rehydrated_entries = [
        row_to_dict(entry)
        for entry in await test_db.all(
            f"SELECT code_key, code_global_id_128, coverage_scope_id, reported_code_system, reported_code, "
            f"negotiation_arrangement, billing_code_type_version, source_name, source_description, rate_count "
            f'FROM "{schema_name}".ptg2_v3_code WHERE snapshot_key = 101 ORDER BY code_key'
        )
    ]
    expected_entries = [
        {
            "code_key": code_key,
            "code_global_id_128": natural_lean_code_global_id_128(
                scope_first, sys_name, code_val, arr, ver, sname, sdesc
            ),
            "coverage_scope_id": scope_first,
            "reported_code_system": sys_name,
            "reported_code": code_val,
            "negotiation_arrangement": arr,
            "billing_code_type_version": ver,
            "source_name": sname,
            "source_description": sdesc,
            "rate_count": rcount,
        }
        for code_key, (sys_name, code_val, arr, ver, sname, sdesc, rcount) in enumerate(_SHARED_TEST_CODE_TUPLES)
    ]
    assert [
        {
            **entry_by_field,
            "code_global_id_128": bytes(entry_by_field["code_global_id_128"]),
            "coverage_scope_id": bytes(entry_by_field["coverage_scope_id"]),
        }
        for entry_by_field in rehydrated_entries
    ] == expected_entries


async def _seed_maintenance_fixtures(test_db: Database, schema_name: str) -> bytes:
    """Seed sealed, expired, and live anchor-heartbeated pins plus retired history and witness rows."""

    block_expired = hashlib.sha256(b"expired-block").digest()
    block_live_first = hashlib.sha256(b"live-block-1").digest()
    block_live_second = hashlib.sha256(b"live-block-2").digest()
    now_utc = datetime.now(timezone.utc)
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_v3_block (block_hash, payload) VALUES (:b1, :p), (:b2, :p), (:b3, :p)',
        b1=block_expired,
        b2=block_live_first,
        b3=block_live_second,
        p=b"compressed-payload",
    )
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_v3_snapshot_layout (snapshot_key, generation, state, build_token, lease_until) '
        "VALUES (501, 'shared_blocks_v4', 'building', 'dead-token', :past), "
        "(502, 'shared_blocks_v4', 'building', 'live-token', :future)",
        past=now_utc - timedelta(hours=2),
        future=now_utc + timedelta(hours=2),
    )
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_block_build_pin '
        "(snapshot_key, build_token, pin_token, block_hash, lease_until) VALUES "
        "(101, 'sealed-token', 'pin-a', :b1, :future), (501, 'dead-token', 'pin-b', :b1, :past), "
        "(502, 'live-token', 'pin-live', :b2, :future), (502, 'live-token', 'pin-live', :b3, :past)",
        b1=block_expired,
        b2=block_live_first,
        b3=block_live_second,
        past=now_utc - timedelta(hours=2),
        future=now_utc + timedelta(hours=2),
    )
    await test_db.status(f'INSERT INTO "{schema_name}".ptg2_v4_npi_scope_history VALUES (901, 0, 1111111111)')
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_v3_source_audit_witness VALUES (101, :p), (902, :p)',
        p=b"compressed-payload",
    )
    await test_db.status(
        f'INSERT INTO "{schema_name}".ptg2_v3_source_audit_witness_part VALUES (101, 1, :p), (902, 1, :p)',
        p=b"compressed-payload",
    )
    return block_expired


async def _assert_maintenance_outcomes(test_db: Database, schema_name: str, block_expired: bytes) -> None:
    """Execute run_ptg2_storage_maintenance and assert non-blocking DDL and pruning invariants."""

    report = await run_ptg2_storage_maintenance(schema_name=schema_name, executor=test_db, batch_rows=10)
    assert "ptg2_v3_block.payload" in report.external_storage_columns_updated
    assert "ptg2_v3_block_p00.payload" in report.external_storage_columns_updated
    assert "ptg2_v3_block_p01.payload" in report.external_storage_columns_updated
    assert "ptg2_v3_graph_owner_lookup_idx" not in report.dropped_indexes
    assert not report.dropped_constraints
    await _assert_protected_indexes(test_db, schema_name)
    assert report.pruned_build_pins == 2

    surviving_pins = [
        row_to_dict(pin_entry)
        for pin_entry in await test_db.all(f'SELECT snapshot_key FROM "{schema_name}".ptg2_block_build_pin')
    ]
    assert [int(pin_entry["snapshot_key"]) for pin_entry in surviving_pins] == [502, 502]
    queued_hashes = [
        bytes(row_to_dict(gc_entry)["block_hash"])
        for gc_entry in await test_db.all(f'SELECT block_hash FROM "{schema_name}".ptg2_v3_gc_candidate')
    ]
    assert queued_hashes == [block_expired]
    assert report.pruned_history_rows == 1
    assert "ptg2_v4_npi_scope_history" in report.detached_empty_history_tables
    assert "ptg_history_index_999001" in report.dropped_indexes
    assert report.pruned_witness_snapshots == 1


async def _assert_protected_indexes(test_db: Database, schema_name: str, *, attached: bool = False) -> None:
    """Check covering columns, uniqueness, live tables and literal prefix matching."""

    index_entries = await test_db.all(
        "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = :schema",
        schema=schema_name,
    )
    definition_by_name = {
        row_to_dict(index_entry)["indexname"]: row_to_dict(index_entry)["indexdef"] for index_entry in index_entries
    }
    assert ("ptg_history_index_999001" in definition_by_name) == attached
    assert "INCLUDE (first_chunk, member_offset, member_count)" in definition_by_name["ptg2_v3_graph_owner_lookup_idx"]
    assert "UNIQUE INDEX" in definition_by_name["ptg2_v3_code_global_id_key"]
    assert {
        "ptg_history_index_999002",
        "ptg_history_index_999003",
        "ptgxhistoryxindexx999004",
    } <= definition_by_name.keys()


def _upgrade_code_dictionary(connection: Any) -> None:
    """Execute the actual online migration, including concurrent DDL."""

    context = MigrationContext.configure(connection=connection)
    with Operations.context(context), context.begin_transaction():
        _load_migration_module().upgrade()


@pytest.mark.asyncio
async def test_online_upgrade_preserves_code_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    pg_url = _test_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")
    schema_name = f"ptg_upgrade_{uuid.uuid4().hex[:12]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    engine = create_async_engine(pg_url)
    test_db = Database(engine=engine, session_factory=async_sessionmaker(engine, expire_on_commit=False))
    try:
        await test_db.execute_ddl(f'CREATE SCHEMA "{schema_name}"')
        for statement in (*_core_snapshot_ddl_statements(schema_name), *_core_storage_ddl_statements(schema_name)):
            await test_db.execute_ddl(statement)
        async with engine.connect() as connection:
            await connection.run_sync(_upgrade_code_dictionary)
        await _assert_protected_indexes(test_db, schema_name, attached=True)
        await test_db.execute_ddl(
            f'ALTER TABLE "{schema_name}".ptg2_v4_npi_scope DETACH PARTITION "{schema_name}".ptg2_v4_npi_scope_history'
        )
        async with engine.connect() as connection:
            await connection.run_sync(_upgrade_code_dictionary)
            await connection.run_sync(_upgrade_code_dictionary)
        await _assert_protected_indexes(test_db, schema_name)
        async with engine.begin() as connection:
            insert_code = f"""
                INSERT INTO "{schema_name}".ptg2_v3_code
                    (snapshot_key, code_key, code_global_id_128, coverage_scope_id, rate_count)
                VALUES ($1, $2, decode(repeat('01', 16), 'hex'), decode(repeat('02', 32), 'hex'), 1)
            """
            await connection.exec_driver_sql(insert_code, (1, 10))
            await connection.exec_driver_sql(insert_code, (2, 10))
            with pytest.raises(IntegrityError) as violation:
                async with connection.begin_nested():
                    await connection.exec_driver_sql(insert_code, (1, 11))
            assert violation.value.orig.sqlstate == "23505"
            assert violation.value.orig.__cause__.constraint_name == "ptg2_v3_code_global_id_key"
    finally:
        await test_db.execute_ddl(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await test_db.disconnect()


@pytest.mark.asyncio
async def test_postgres_code_dict_and_maintenance(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify end-to-end dual-read parity, online backfill, STORAGE EXTERNAL, index cleanup, and pruning on Postgres."""

    pg_url = _test_postgres_url()
    if not pg_url:
        pytest.skip("TEST_POSTGRES_URL not configured")

    schema_name = f"ptg_t4_{uuid.uuid4().hex[:12]}"
    engine = create_async_engine(pg_url)
    test_db = Database(engine=engine, session_factory=async_sessionmaker(engine, expire_on_commit=False))
    monkeypatch.setattr(serving, "PTG2_SCHEMA", schema_name)
    try:
        await _setup_test_schema(test_db, schema_name)
        await _verify_sql_digest_parity(test_db)
        await _seed_test_snapshots(test_db, schema_name)
        await _verify_compaction_and_serving(test_db, schema_name)
        await _verify_audit_and_rehydration(test_db, schema_name, monkeypatch)
        expired_hash = await _seed_maintenance_fixtures(test_db, schema_name)
        await _assert_maintenance_outcomes(test_db, schema_name, expired_hash)
    finally:
        await test_db.execute_ddl(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await test_db.disconnect()


class _ScalarResult:
    def __init__(self, values: list[str]) -> None:
        self._values = values

    def scalars(self) -> _ScalarResult:
        return self

    def all(self) -> list[str]:
        return list(self._values)


class _LockTimeoutError(RuntimeError):
    sqlstate = "55P03"


class _LockContendedBind:
    def __init__(self, pending_by_table: dict[str, list[str]]) -> None:
        self._pending_by_table = pending_by_table
        self.driver_statements: list[str] = []
        self.alter_attempts = 0

    def execute(self, _statement: Any, params: dict[str, Any]) -> _ScalarResult:
        return _ScalarResult(self._pending_by_table.get(str(params["table_name"]), []))

    def exec_driver_sql(self, statement: str) -> None:
        self.driver_statements.append(statement)
        if statement.startswith("ALTER TABLE ONLY"):
            self.alter_attempts += 1
            raise _LockTimeoutError("canceling statement due to lock timeout")


def test_apply_external_storage_fails_when_lock_retries_exhaust(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exhausting non-blocking lock retries raises RuntimeError naming every unresolved relation."""

    from contextlib import nullcontext
    from types import SimpleNamespace

    migration = _load_migration_module()
    bind = _LockContendedBind(
        {
            "ptg2_v3_block": ["ptg2_v3_block", "ptg2_v3_block_p00"],
            "ptg2_artifact_blob_chunk": ["ptg2_artifact_blob_chunk"],
        }
    )
    sleep_calls: list[float] = []
    monkeypatch.setattr(migration.op, "get_context", lambda: SimpleNamespace(autocommit_block=nullcontext))
    monkeypatch.setattr(migration.time, "sleep", sleep_calls.append)

    with pytest.raises(RuntimeError, match="Could not apply STORAGE EXTERNAL") as exc_info:
        migration._apply_external_storage(bind, "mrf")

    message = str(exc_info.value)
    assert "mrf.ptg2_v3_block.payload" in message
    assert "mrf.ptg2_v3_block_p00.payload" in message
    assert "mrf.ptg2_artifact_blob_chunk.payload" in message
    expected_per_relation = migration._MAX_LOCK_RETRIES + 1
    assert bind.alter_attempts == 3 * expected_per_relation
    assert len(sleep_calls) == 3 * migration._MAX_LOCK_RETRIES
    assert bind.driver_statements.count("ROLLBACK") == 3 * expected_per_relation


@pytest.mark.asyncio
async def test_audit_sample_code_dict_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default sample loading uses one query when legacy codes resolve and retries code dict if absent."""

    from unittest.mock import AsyncMock

    occurrence_id = b"z" * 32
    base_record_by_field = {
        "occurrence_id": occurrence_id,
        "code_key": 0,
        "provider_set_key": 1,
        "price_key": 2,
        "source_key": 0,
        "npi": 1_234_567_890,
        "atom_ordinal": 0,
        "atom_key": 3,
    }
    metadata_by_field = {
        "sample_count": 1,
        "sample_digest": persisted_audit_sample_digest([base_record_by_field]),
        "source_count": 1,
    }
    all_mock = AsyncMock(
        side_effect=[
            [{**base_record_by_field, "reported_code_system": None, "reported_code": None}],
            [{**base_record_by_field, "reported_code_system": "CPT", "reported_code": "99213"}],
        ]
    )
    first_mock = AsyncMock(
        side_effect=[
            {"rel_0": True, "rel_1": True, "rel_2": True, "rel_3": True},
            {"present": 1},
        ]
    )
    monkeypatch.setattr(plan_store.db, "engine", object())
    monkeypatch.setattr(plan_store.db, "all", all_mock)
    monkeypatch.setattr(plan_store.db, "first", first_mock)

    loaded = await plan_store.load_persisted_audit_sample(
        schema_name="mrf",
        snapshot_key=42,
        expected_metadata=metadata_by_field,
    )
    assert (loaded.records[0].code_system, loaded.records[0].code) == ("CPT", "99213")
    assert all_mock.await_count == 2
    assert first_mock.await_count == 2
    assert "ptg2_v3_code" in all_mock.await_args_list[0].args[0]
    assert "ptg2_snapshot_code_map" in all_mock.await_args_list[1].args[0]

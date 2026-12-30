# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for PTG V4 retirement guards, draining GC, and lock-safe source GC."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import uuid
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from db.connection import Database
from process.ptg_parts import ptg2_shared_gc as shared_gc
from process.ptg_parts import ptg2_shared_gc_drain as shared_gc_drain
from process.ptg_parts import ptg2_source_snapshot_gc as source_snapshot_gc
from process.ptg_parts import source_snapshot_control as snapshot_control
from process.ptg_parts import source_snapshot_control_policy as control_policy
from process.ptg_parts import source_snapshot_references as snapshot_refs
from process.ptg_parts.ptg2_shared_blocks import SharedBlockReference, shared_block_hash
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_MAP_BLOCK_KIND,
    PTG2_V4_SHARED_GENERATION,
    encode_v4_snapshot_map_pack,
)
from tests.ptg2_shared_gc_postgres_support import _drop_test_schema_and_disconnect
from tests.ptg2_shared_gc_schema_support import _create_gc_block_schema, _create_gc_layout_schema
from tests.ptg2_shared_gc_test_support import _hash

SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts" / "devops"


def _load_devops_script(module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, SCRIPT_DIR / f"{module_name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _encode_base_map_pack(block_hashes: tuple[bytes, ...], *, block_key_start: int = 0) -> tuple[bytes, bytes]:
    coords = tuple(
        SharedBlockReference(
            object_kind="npi_groups_exact",
            block_key=block_key_start + idx,
            fragment_no=0,
            entry_count=1,
            raw_byte_count=1,
            block_hash=block_hash,
        )
        for idx, block_hash in enumerate(block_hashes)
    )
    payload = encode_v4_snapshot_map_pack("npi_groups_exact", coords)
    pack_hash = shared_block_hash(
        format_version=2,
        object_kind=PTG2_V4_MAP_BLOCK_KIND,
        codec="none",
        payload=payload,
    )
    return pack_hash, payload


def _v4_manifest(source_key: str, snapshot_key: int, generation: str = "shared_blocks_v4") -> dict[str, object]:
    return {
        "serving_index": {
            "arch_version": "postgres_binary_v3",
            "storage_generation": generation,
            "source_key": source_key,
            "shared_snapshot_key": snapshot_key,
        }
    }


def test_gc_zero_and_negative_limits():
    """Verify explicit zero disables phases and negative limits fail closed."""

    assert shared_gc._layout_batch_rows(0) == 0
    assert shared_gc._block_gc_max_rows(0) == 0
    assert shared_gc._block_gc_max_bytes(0) == 0
    for validator in (shared_gc._layout_batch_rows, shared_gc._block_gc_max_rows, shared_gc._block_gc_max_bytes):
        with pytest.raises(ValueError, match="non-negative"):
            validator(-1)

    class _TablesOnlyExecutor:
        def __init__(self):
            self.queries: list[str] = []

        async def all(self, statement: str, **_params):
            self.queries.append(statement)
            if "information_schema.tables" in statement:
                return [{"table_name": name} for name in shared_gc._SHARED_TABLE_NAMES]
            raise AssertionError(f"unexpected query on zero limit: {statement}")

    executor = _TablesOnlyExecutor()
    plan = asyncio.run(
        shared_gc.build_ptg2_shared_gc_plan(schema_name="mrf", executor=executor, max_layouts=0, max_rows=0)
    )
    assert plan.layouts == shared_gc.PTG2SharedLayoutGCStats()
    assert plan.sweep == shared_gc.PTG2SharedBlockSweepPlan()
    released = asyncio.run(
        shared_gc.release_unbound_ptg2_shared_layouts(schema_name="mrf", executor=executor, max_layouts=0)
    )
    swept = asyncio.run(shared_gc.sweep_ptg2_shared_blocks(schema_name="mrf", executor=executor, max_rows=0))
    assert released == shared_gc.PTG2SharedLayoutGCStats()
    assert swept == shared_gc.PTG2SharedBlockSweepPlan()


def test_preview_and_execution_eligibility_match():
    """Preview and execution SQL must share the exact same layout eligibility predicate."""

    predicate = shared_gc._layout_eligibility_where_sql('"mrf"')
    assert "cleanup_pending_at IS NOT NULL" in predicate
    assert "ptg2_v3_layout_fingerprint" in predicate
    assert predicate in shared_gc._layout_plan_sql("mrf")
    assert predicate in shared_gc._lock_layouts_sql("mrf")
    assert predicate in shared_gc._release_layouts_sql("mrf")


def test_dense_fragments_stage_v4_children():
    """Non-map V4 dense tables drain before map packs, targets, and CAS queueing."""

    ctes, _deps, guards, count_expr = shared_gc._dense_layout_delete_fragments(
        '"mrf"',
        v4_dense_tables=shared_gc.PTG2_V4_DENSE_LAYOUT_TABLES,
    )
    map_ready_pos = ctes.index("map_ready_layouts AS MATERIALIZED")
    for table_name in shared_gc.PTG2_V4_NON_MAP_DENSE_TABLES:
        assert ctes.index(table_name) < map_ready_pos
    assert ctes.index("ptg2_v4_finalizer_map_target") > map_ready_pos
    assert ctes.index("ptg2_v4_snapshot_map_pack") > map_ready_pos
    assert "deleted_v4_npi_scope" in count_expr
    assert "ptg2_v4_pattern" in guards
    release_sql = shared_gc._release_layouts_sql("mrf", v4_dense_tables=shared_gc.PTG2_V4_DENSE_LAYOUT_TABLES)
    assert "CAST(:v4_block_snapshot_keys AS bigint[])" in release_sql
    assert "v4_hash.snapshot_key IN (SELECT snapshot_key FROM ready_layouts" in release_sql


def test_gc_cli_drain_and_grace(monkeypatch, capsys):
    """CLI rejects --drain without --execute and forwards drain/grace options cleanly."""

    with pytest.raises(SystemExit) as exc_info:
        asyncio.run(shared_gc._amain(["--drain"]))
    assert exc_info.value.code == 2

    drain_mock = AsyncMock(
        return_value=shared_gc_drain.PTG2SharedGCDrainStats(
            layouts=shared_gc.PTG2SharedLayoutGCStats(2, 5, 100),
            sweep=shared_gc.PTG2SharedBlockSweepPlan((_hash(1),), 20),
            layout_batches=2,
            sweep_batches=1,
            reachability_scans=1,
            packs_decoded=3,
            is_complete=True,
        )
    )
    monkeypatch.setattr(shared_gc_drain, "drain_ptg2_shared_gc", drain_mock)
    asyncio.run(
        shared_gc._amain(
            [
                "--schema",
                "mrf",
                "--execute",
                "--drain",
                "--grace-seconds",
                "0",
                "--max-layouts",
                "4",
                "--max-rows",
                "10",
                "--max-batches",
                "5",
                "--reachability-window-rows",
                "32",
            ]
        )
    )
    drain_mock.assert_awaited_once()
    drain_options = drain_mock.await_args.kwargs["options"]
    assert drain_options.grace_seconds == 0
    assert drain_options.max_layouts == 4
    assert drain_options.max_rows == 10
    assert drain_options.max_batches == 5
    assert drain_options.reachability_window_rows == 32
    output = capsys.readouterr().out
    assert "reachability_scans=1" in output
    assert "packs_decoded=3" in output
    assert "drain_complete=true" in output


_SUCCESSOR_MISMATCH_CASES = (
    ("shared_blocks_v4", "shared_blocks_v3", "snap-v4", "snap-v4", "valid", "does not match expected_generation"),
    ("shared_blocks_v3", None, "snap-v3", "snap-v3", "valid", "must differ from snapshot_id"),
    ("shared_blocks_v3", None, "snap-v4", "snap-other", "valid", "current active snapshot"),
    ("shared_blocks_v3", None, "snap-v4", "snap-v4", "missing", "was not found"),
    ("shared_blocks_v3", None, "snap-v4", "snap-v4", "validated", "is not published"),
    ("shared_blocks_v3", None, "snap-v4", "snap-v4", "v3", "not a valid shared_blocks_v4"),
    ("shared_blocks_v3", None, "snap-v4", "snap-v4", "other_src", "belongs to source_key src_b"),
)


def _successor_fixture(kind: str) -> dict[str, object] | None:
    if kind == "missing":
        return None
    if kind == "validated":
        return {"status": "validated", "manifest": _v4_manifest("src_a", 99)}
    if kind == "v3":
        return {"status": "published", "manifest": _v4_manifest("src_a", 99, "shared_blocks_v3")}
    if kind == "other_src":
        return {"status": "published", "manifest": _v4_manifest("src_b", 99)}
    return {"status": "published", "manifest": _v4_manifest("src_a", 99, "shared_blocks_v4")}


def test_removal_policy_generation_and_successor():
    """Generation and active V4 successor guards fail closed on every mismatch."""

    assert control_policy.normalize_expected_generation("SHARED_BLOCKS_V3") == "shared_blocks_v3"
    assert control_policy.normalize_expected_generation(None) is None
    with pytest.raises(ValueError, match="expected_generation"):
        control_policy.normalize_expected_generation("shared_blocks_v1")

    assert (
        control_policy.successor_removal_reasons(
            snapshot_id="snap-v3",
            target_source_key="src_a",
            storage_generation="shared_blocks_v3",
            expected_generation="shared_blocks_v3",
            expected_active_v4_successor="snap-v4",
            active_snapshot_id="snap-v4",
            successor_snapshot=_successor_fixture("valid"),
        )
        == []
    )
    for gen, exp_gen, exp_succ, active_id, fixture_kind, expected_text in _SUCCESSOR_MISMATCH_CASES:
        reasons = control_policy.successor_removal_reasons(
            snapshot_id="snap-v3",
            target_source_key="src_a",
            storage_generation=gen,
            expected_generation=exp_gen,
            expected_active_v4_successor=exp_succ,
            active_snapshot_id=active_id,
            successor_snapshot=_successor_fixture(fixture_kind),
        )
        assert any(expected_text in reason for reason in reasons), reasons


def test_devops_remove_and_retire_scripts(monkeypatch, capsys):
    """Devops removal and predecessor-retirement CLIs forward flags accurately."""

    remove_mod = _load_devops_script("ptg2_remove_source_snapshot")
    plan_mock = AsyncMock(return_value={"removable": True, "executed": False})
    monkeypatch.setattr(snapshot_control, "build_source_snapshot_remove_plan", plan_mock)
    monkeypatch.setattr(remove_mod, "_db_connection", lambda: type("_DB", (), {"disconnect": AsyncMock()})())
    assert (
        remove_mod.main(
            [
                "--snapshot-id",
                "snap-v3",
                "--source-key",
                "src_a",
                "--expected-generation",
                "shared_blocks_v3",
                "--expected-active-v4-successor",
                "snap-v4",
            ]
        )
        == 0
    )
    assert plan_mock.await_args.kwargs == {
        "snapshot_id": "snap-v3",
        "source_key": "src_a",
        "expected_generation": "shared_blocks_v3",
        "expected_active_v4_successor": "snap-v4",
    }

    retire_mod = _load_devops_script("ptg2_retire_source_predecessor")
    capsys.readouterr()
    assert (
        retire_mod.main(
            [
                "--source-key",
                "src_a",
                "--current-snapshot-id",
                "snap-v4",
                "--predecessor-snapshot-id",
                "snap-v3",
                "--actor",
                "ops",
                "--reason",
                "v4 cutover complete",
                "--idempotency-key",
                "retire-001",
            ]
        )
        == 0
    )
    dry_run_payload = json.loads(capsys.readouterr().out)
    assert dry_run_payload["executed"] is False
    assert dry_run_payload["source_key"] == "src_a"
    assert len(dry_run_payload["request_digest"]) == 64


def test_source_gc_lock_and_control_refs(monkeypatch):
    """Source GC takes no LOCK TABLE and guards control-plane pins and bindings."""

    statements: list[str] = []

    class _LockConn:
        async def status(self, statement: str, **_params):
            statements.append(statement)
            return 0

    asyncio.run(source_snapshot_gc._lock_ptg2_pointer_state(_LockConn(), "mrf", lock_timeout="5s"))
    assert all("LOCK TABLE" not in stmt.upper() for stmt in statements)
    assert any("pg_advisory_xact_lock" in stmt for stmt in statements)
    anti_joins = source_snapshot_gc._control_snapshot_anti_joins_sql(("registry_schema",), ("control_plane_schema",))
    assert '"registry_schema".hp_plan_release_binding' in anti_joins
    assert '"control_plane_schema".hp_snapshot_pin' in anti_joins
    assert "ptg2_current_source_snapshot" in source_snapshot_gc._DELETE_GC_SNAPSHOTS_SQL
    assert "plan_release_snapshot_binding" in source_snapshot_gc._DELETE_GC_SNAPSHOTS_SQL

    monkeypatch.setattr(snapshot_refs, "_control_schema_name", lambda: "control_plane_schema")
    monkeypatch.setattr(snapshot_refs, "plan_registry_schema", lambda: "registry_schema")

    class _CatalogExecutor:
        async def all(self, _statement: str, **_params):
            return [
                {
                    "source_header_exists": True,
                    "bindings_exist": True,
                    "header_exists": True,
                    "registry_pins_exist": False,
                    "control_bindings_exist": True,
                    "control_pins_exist": True,
                }
            ]

    schemas = asyncio.run(snapshot_refs.control_reference_schemas(_CatalogExecutor(), "mrf"))
    assert schemas.binding_schemas == ("registry_schema", "control_plane_schema")
    assert schemas.pin_schemas == ("control_plane_schema",)
    reasons = control_policy.snapshot_remove_reasons(
        source_key="src_a",
        manifest_source_key="src_a",
        manifest_snapshot_key=10,
        snapshot_status="published",
        references={"control_snapshot_pins": ["rollback:op-1"]},
    )
    assert any("control-plane snapshot pin" in reason for reason in reasons)


async def _create_v4_map_tables(connection, schema: str) -> None:
    """Create V4 map root, pack, and finalizer target tables in a test schema."""

    pack_columns = (
        f"snapshot_key bigint NOT NULL REFERENCES {schema}.ptg2_v3_snapshot_layout(snapshot_key) ON DELETE CASCADE, "
        "object_kind text NOT NULL, pack_no int NOT NULL, first_block_key bigint NOT NULL, "
        "first_fragment_no int NOT NULL, last_block_key bigint NOT NULL, last_fragment_no int NOT NULL, "
        "coordinate_count int NOT NULL, entry_count int NOT NULL, map_block_hash bytea NOT NULL, "
        "PRIMARY KEY (snapshot_key, object_kind, pack_no)"
    )
    for root_table in ("ptg2_v4_snapshot_map_root", "ptg2_v4_finalizer_map_root"):
        await connection.status(
            f"CREATE TABLE {schema}.{root_table}("
            f"snapshot_key bigint PRIMARY KEY REFERENCES {schema}.ptg2_v3_snapshot_layout(snapshot_key) ON DELETE CASCADE, "
            "state text NOT NULL)"
        )
    for pack_table in ("ptg2_v4_snapshot_map_pack", "ptg2_v4_finalizer_map_pack"):
        await connection.status(f"CREATE TABLE {schema}.{pack_table}({pack_columns})")
    await connection.status(
        f"CREATE TABLE {schema}.ptg2_v4_finalizer_map_target("
        f"snapshot_key bigint NOT NULL REFERENCES {schema}.ptg2_v3_snapshot_layout(snapshot_key) ON DELETE CASCADE, "
        "block_hash bytea NOT NULL, PRIMARY KEY (snapshot_key, block_hash))"
    )


async def _create_unpartitioned_v4_gc_schema(connection, schema: str) -> None:
    """Create shared GC schema plus unpartitioned V4 dense tables for batching proofs."""

    await _create_gc_layout_schema(connection, schema)
    await _create_gc_block_schema(connection, schema)
    await connection.status(
        f"ALTER TABLE {schema}.ptg2_v3_block ADD COLUMN format_version int NOT NULL DEFAULT 2, "
        "ADD COLUMN object_kind text NOT NULL DEFAULT 'npi_groups_exact', "
        "ADD COLUMN codec text NOT NULL DEFAULT 'none', "
        "ADD COLUMN entry_count int NOT NULL DEFAULT 1, "
        "ADD COLUMN raw_byte_count bigint NOT NULL DEFAULT 1, "
        "ADD COLUMN payload bytea NOT NULL DEFAULT '\\x00'::bytea"
    )
    await _create_v4_map_tables(connection, schema)
    for table_name in shared_gc.PTG2_V4_NON_MAP_DENSE_TABLES:
        await connection.status(
            f"CREATE TABLE {schema}.{table_name}("
            f"snapshot_key bigint NOT NULL REFERENCES {schema}.ptg2_v3_snapshot_layout(snapshot_key) ON DELETE CASCADE, "
            "row_no int NOT NULL, PRIMARY KEY (snapshot_key, row_no))"
        )


async def _insert_v4_blocks_and_pack(
    connection,
    schema: str,
    *,
    snapshot_key: int,
    data_hashes: tuple[bytes, ...],
    target_hashes: tuple[bytes, ...],
) -> bytes:
    pack_hash, pack_payload = _encode_base_map_pack(data_hashes)
    for block_hash in (*data_hashes, *target_hashes):
        await connection.status(
            f"INSERT INTO {schema}.ptg2_v3_block (block_hash, stored_byte_count) "
            "VALUES (:h, 10) ON CONFLICT DO NOTHING",
            h=block_hash,
        )
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v3_block "
        "(block_hash, stored_byte_count, format_version, object_kind, codec, entry_count, raw_byte_count, payload) "
        "VALUES (:h, :sz, 2, :kind, 'none', :cnt, :sz, :payload) ON CONFLICT DO NOTHING",
        h=pack_hash,
        sz=len(pack_payload),
        kind=PTG2_V4_MAP_BLOCK_KIND,
        cnt=len(data_hashes),
        payload=pack_payload,
    )
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v4_snapshot_map_pack VALUES "
        "(:k, 'npi_groups_exact', 0, 0, 0, :last_k, 0, :cnt, :cnt, :h)",
        k=snapshot_key,
        last_k=len(data_hashes) - 1,
        cnt=len(data_hashes),
        h=pack_hash,
    )
    return pack_hash


async def _insert_v4_dense_layout(
    connection,
    schema: str,
    *,
    snapshot_key: int,
    non_map_rows: int,
    data_hashes: tuple[bytes, ...],
    target_hashes: tuple[bytes, ...],
) -> bytes:
    """Seed one sealed V4 layout with non-map dense rows, target rows, and base map pack."""

    await connection.status(
        f"INSERT INTO {schema}.ptg2_v3_snapshot_layout "
        "(snapshot_key, generation, state, created_at, heartbeat_at, lease_until) "
        "VALUES (:k, :g, 'sealed', now(), now(), NULL)",
        k=snapshot_key,
        g=PTG2_V4_SHARED_GENERATION,
    )
    for root_table in ("ptg2_v4_snapshot_map_root", "ptg2_v4_finalizer_map_root"):
        await connection.status(
            f"INSERT INTO {schema}.{root_table} (snapshot_key, state) VALUES (:k, 'complete')",
            k=snapshot_key,
        )
    pack_hash = await _insert_v4_blocks_and_pack(
        connection,
        schema,
        snapshot_key=snapshot_key,
        data_hashes=data_hashes,
        target_hashes=target_hashes,
    )
    for target_hash in target_hashes:
        await connection.status(
            f"INSERT INTO {schema}.ptg2_v4_finalizer_map_target (snapshot_key, block_hash) VALUES (:k, :h)",
            k=snapshot_key,
            h=target_hash,
        )
    for table_name in shared_gc.PTG2_V4_NON_MAP_DENSE_TABLES:
        await connection.status(
            f"INSERT INTO {schema}.{table_name} (snapshot_key, row_no) SELECT :k, gs FROM generate_series(1, :n) AS gs",
            k=snapshot_key,
            n=non_map_rows,
        )
    return pack_hash


async def _queued_candidate_hashes(conn, schema: str) -> set[bytes]:
    return {bytes(row[0]) for row in await conn.all(f"SELECT block_hash FROM {schema}.ptg2_v3_gc_candidate")}


async def _run_dense_release_step(conn, schema_name: str, layout_keys: tuple[int, ...]):
    return await shared_gc._release_layouts_ready_step(
        conn,
        schema_name=schema_name,
        building_max_age_seconds=21_600,
        grace_seconds=0,
        max_layouts=2,
        layout_keys=layout_keys,
        dense_batch_rows=2,
    )


@pytest.mark.asyncio
async def test_pg_v4_dense_batch_delete():
    """V4 dense child batches drain before target/pack rows, CAS queueing, and layout delete."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_v4_dense_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    try:
        async with database.acquire() as conn:
            await conn.status(f"CREATE SCHEMA {schema}")
            await _create_unpartitioned_v4_gc_schema(conn, schema)
            pack_10 = await _insert_v4_dense_layout(
                conn,
                schema,
                snapshot_key=10,
                non_map_rows=5,
                data_hashes=(_hash(1),),
                target_hashes=(_hash(2), _hash(3), _hash(4)),
            )
            pack_20 = await _insert_v4_dense_layout(
                conn, schema, snapshot_key=20, non_map_rows=1, data_hashes=(_hash(5),), target_hashes=(_hash(6),)
            )
            step1, more1 = await _run_dense_release_step(conn, schema_name, (10, 20))
            assert step1.logical_layout_count == 1 and more1 is True
            first_queued_hashes = await _queued_candidate_hashes(conn, schema)
            assert first_queued_hashes == {pack_20, _hash(5), _hash(6)}
            assert await conn.scalar(f"SELECT count(*) FROM {schema}.ptg2_v4_npi_scope WHERE snapshot_key = 10") == 3
            assert (
                await conn.scalar(f"SELECT count(*) FROM {schema}.ptg2_v4_finalizer_map_target WHERE snapshot_key = 10")
                == 3
            )
            step2, more2 = await _run_dense_release_step(conn, schema_name, (10,))
            assert step2.logical_layout_count == 0 and more2 is True
            assert await _queued_candidate_hashes(conn, schema) == first_queued_hashes
            for _step in range(3):
                _step_n, more_n = await _run_dense_release_step(conn, schema_name, (10,))
                if not more_n:
                    break
            assert await conn.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_snapshot_layout") == 0
            final_queued_hashes = await _queued_candidate_hashes(conn, schema)
            assert final_queued_hashes == {pack_10, pack_20, _hash(1), _hash(2), _hash(3), _hash(4), _hash(5), _hash(6)}
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


@pytest.mark.asyncio
async def test_pg_preview_execution_parity():
    """Cleanup-pending building layouts without fingerprints match in preview and execution."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_parity_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    try:
        async with database.acquire() as conn:
            await conn.status(f"CREATE SCHEMA {schema}")
            await _create_gc_layout_schema(conn, schema)
            await _create_gc_block_schema(conn, schema)
            await conn.status(
                f"INSERT INTO {schema}.ptg2_v3_snapshot_layout "
                "(snapshot_key, generation, state, created_at, heartbeat_at, lease_until) VALUES "
                "(10, 'shared_blocks_v3', 'building', now(), now(), NULL), "
                "(20, 'shared_blocks_v3', 'building', now(), now(), NULL)"
            )
            await conn.status(
                f"INSERT INTO {schema}.ptg2_layout_build_candidate (snapshot_key, cleanup_pending_at) "
                "VALUES (10, now()), (20, now())"
            )
            await conn.status(f"INSERT INTO {schema}.ptg2_v3_layout_fingerprint (snapshot_key) VALUES (20)")
            preview = await shared_gc.build_shared_layout_release_plan(
                schema_name=schema_name, executor=conn, require_shared=True
            )
            released = await shared_gc.release_unbound_ptg2_shared_layouts(
                schema_name=schema_name, executor=conn, grace_seconds=0, require_shared=True
            )
            assert preview.logical_layout_count == 1
            assert released.logical_layout_count == 1
            remaining_keys = [
                int(row[0]) for row in await conn.all(f"SELECT snapshot_key FROM {schema}.ptg2_v3_snapshot_layout")
            ]
            assert remaining_keys == [20]
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


async def _insert_delta_v4_building_layout(connection, schema: str, block_hash: bytes) -> None:
    """Insert a concurrently building V4 root referencing one candidate CAS block."""

    pack_delta, payload_delta = _encode_base_map_pack((block_hash,))
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v3_snapshot_layout "
        "(snapshot_key, generation, state, created_at, heartbeat_at, lease_until) "
        "VALUES (60, :g, 'building', now(), now(), now() + interval '1 hour')",
        g=PTG2_V4_SHARED_GENERATION,
    )
    await connection.status(f"INSERT INTO {schema}.ptg2_v4_snapshot_map_root VALUES (60, 'building')")
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v3_block "
        "(block_hash, stored_byte_count, format_version, object_kind, codec, entry_count, raw_byte_count, payload) "
        "VALUES (:h, :sz, 2, :kind, 'none', 1, :sz, :payload)",
        h=pack_delta,
        sz=len(payload_delta),
        kind=PTG2_V4_MAP_BLOCK_KIND,
        payload=payload_delta,
    )
    await connection.status(
        f"INSERT INTO {schema}.ptg2_v4_snapshot_map_pack VALUES (60, 'npi_groups_exact', 0, 0, 0, 0, 0, 1, 1, :h)",
        h=pack_delta,
    )


@pytest.mark.asyncio
async def test_pg_drain_amortized_and_delta(monkeypatch):
    """Draining sweep amortizes one sealed V4 scan across sub-batches and respects delta roots."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_drain_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    monkeypatch.setattr(shared_gc, "db", database)
    monkeypatch.setattr(shared_gc_drain, "db", database)
    try:
        async with database.acquire() as conn:
            await conn.status(f"CREATE SCHEMA {schema}")
            await _create_unpartitioned_v4_gc_schema(conn, schema)
            await _insert_v4_dense_layout(
                conn, schema, snapshot_key=50, non_map_rows=0, data_hashes=(_hash(1),), target_hashes=()
            )
            await conn.status(
                f"INSERT INTO {schema}.ptg2_snapshot (snapshot_id, manifest) VALUES ('live-v4', '{{}}'::jsonb)"
            )
            await conn.status(f"INSERT INTO {schema}.ptg2_v3_snapshot_binding VALUES ('live-v4', 50)")
            for idx in range(1, 7):
                await conn.status(
                    f"INSERT INTO {schema}.ptg2_v3_block (block_hash, stored_byte_count) VALUES (:h, 10) ON CONFLICT DO NOTHING",
                    h=_hash(idx),
                )
                await conn.status(
                    f"INSERT INTO {schema}.ptg2_v3_gc_candidate (block_hash, eligible_at, queued_at) "
                    "VALUES (:h, now() - interval '1 hour', now() - interval '2 hours')",
                    h=_hash(idx),
                )
        delta_injected = {"done": False}
        orig_delete = shared_gc_drain._delete_window_subbatch

        async def _inject_delta_and_delete(connection, **kwargs):
            if not delta_injected["done"]:
                delta_injected["done"] = True
                await _insert_delta_v4_building_layout(connection, schema, _hash(6))
            return await orig_delete(connection, **kwargs)

        monkeypatch.setattr(shared_gc_drain, "_delete_window_subbatch", _inject_delta_and_delete)
        stats = await shared_gc_drain.drain_ptg2_shared_gc(
            schema_name=schema_name,
            options=shared_gc_drain.PTG2SharedGCDrainOptions(
                max_layouts=0, max_rows=2, max_bytes=1_000, reachability_window_rows=10
            ),
            require_shared=True,
        )
        assert stats.reachability_scans == 1 and stats.sweep_batches == 3
        assert set(stats.sweep.selected_hashes) == {_hash(2), _hash(3), _hash(4), _hash(5)}
        async with database.acquire() as conn:
            blocks = {bytes(row[0]) for row in await conn.all(f"SELECT block_hash FROM {schema}.ptg2_v3_block")}
            assert {_hash(1), _hash(6)} <= blocks
            assert await conn.scalar(f"SELECT count(*) FROM {schema}.ptg2_v3_gc_candidate") == 0
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


@pytest.mark.asyncio
async def test_pg_removal_expires_unbound_lease(monkeypatch):
    """Explicit snapshot removal expires future sealed lease_until only when unbound."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_lease_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    try:
        async with database.acquire() as conn:
            await conn.status(f"CREATE SCHEMA {schema}")
            await _create_gc_layout_schema(conn, schema)
            await _create_gc_block_schema(conn, schema)
            await conn.status(
                f"INSERT INTO {schema}.ptg2_v3_snapshot_layout "
                "(snapshot_key, generation, state, created_at, heartbeat_at, lease_until) VALUES "
                "(10, 'shared_blocks_v3', 'sealed', now(), now(), now() + interval '6 hours'), "
                "(20, 'shared_blocks_v3', 'sealed', now(), now(), now() + interval '6 hours')"
            )
            await conn.status(f"INSERT INTO {schema}.ptg2_snapshot VALUES ('s20', '{{}}'::jsonb)")
            await conn.status(f"INSERT INTO {schema}.ptg2_v3_snapshot_binding VALUES ('s20', 20)")
        async with database.transaction() as session:
            await snapshot_control._expire_unbound_layout_leases(session, schema=schema_name, layout_keys=(10, 20))
        async with database.acquire() as conn:
            expired_by_key = {
                int(row[0]): bool(row[1])
                for row in await conn.all(
                    f"SELECT snapshot_key, (lease_until <= now()) AS expired FROM {schema}.ptg2_v3_snapshot_layout"
                )
            }
            assert expired_by_key == {10: True, 20: False}
            released = await shared_gc.release_unbound_ptg2_shared_layouts(
                schema_name=schema_name, executor=conn, grace_seconds=0, require_shared=True
            )
            assert released.logical_layout_count == 1
    finally:
        await _drop_test_schema_and_disconnect(database, schema)


@pytest.mark.asyncio
async def test_pg_source_gc_antijoin_safety(monkeypatch):
    """Source GC refuses deleting a pinned snapshot without taking table locks."""

    if os.getenv("HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST") != "1":
        pytest.skip("set HLTHPRT_PTG2_SHARED_GC_POSTGRES_TEST=1")
    database = Database()
    schema_name = f"ptg2_srcgc_{uuid.uuid4().hex}"
    schema = f'"{schema_name}"'
    await database.connect()
    try:
        async with database.acquire() as conn:
            await conn.status(f"CREATE SCHEMA {schema}")
            await conn.status(
                f"CREATE TABLE {schema}.ptg2_snapshot (snapshot_id varchar(96) PRIMARY KEY, status text, manifest jsonb)"
            )
            for tbl in (
                "ptg2_v3_snapshot_scope",
                "ptg2_v3_snapshot_binding",
                "ptg2_artifact_manifest",
                "ptg2_snapshot_pin",
                "plan_release_snapshot_pin",
                "plan_release_snapshot_binding",
            ):
                await conn.status(f"CREATE TABLE {schema}.{tbl} (snapshot_id varchar(96))")
            await conn.status(f"CREATE TABLE {schema}.ptg2_artifact_blob_chunk (artifact_id text)")
            await conn.status(f"ALTER TABLE {schema}.ptg2_artifact_manifest ADD COLUMN artifact_id text")
            for ptr_tbl in ("ptg2_current_snapshot", "ptg2_current_source_snapshot", "ptg2_current_plan_source"):
                await conn.status(
                    f"CREATE TABLE {schema}.{ptr_tbl} (snapshot_id varchar(96), previous_snapshot_id varchar(96))"
                )
            await conn.status(f"CREATE TABLE {schema}.hp_snapshot_pin (snapshot_id varchar(96))")
            await conn.status(
                f"INSERT INTO {schema}.ptg2_snapshot VALUES ('snap-1', 'published', CAST(:m AS jsonb))",
                m=json.dumps(_v4_manifest("src_a", 10)),
            )
            await conn.status(f"INSERT INTO {schema}.ptg2_v3_snapshot_binding VALUES ('snap-1')")
            await conn.status(f"INSERT INTO {schema}.hp_snapshot_pin VALUES ('snap-1')")
            with pytest.raises(RuntimeError, match="snapshot deletion set changed"):
                await source_snapshot_gc._delete_snapshot_gc_metadata(
                    conn, schema_name, ["snap-1"], control_pin_schemas=(schema_name,)
                )
    finally:
        await _drop_test_schema_and_disconnect(database, schema)

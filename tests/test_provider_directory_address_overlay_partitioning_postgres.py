# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for hybrid deterministic LIST (source_id) overlay partitioning."""

from __future__ import annotations

import asyncio
import importlib
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from db.connection import Database
from process import address_corroboration_parallel_io as parallel_io
from process import provider_directory_address_overlay_alias_fast as alias_fast
from process import provider_directory_address_overlay_partitioning as part
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
from process import provider_directory_address_overlay_verify as overlay_verify
from process import provider_directory_serving_recovery_receipts as recovery_receipts

fhir = importlib.import_module("process.provider_directory_fhir")
pytestmark = pytest.mark.asyncio

_DSN_ENV = "HLTHPRT_OVERLAY_PARTITION_TEST_DSN"
_ADDR_1 = "11111111-1111-1111-1111-111111111111"
_ADDR_2 = "22222222-2222-2222-2222-222222222222"
_ADDR_3 = "33333333-3333-3333-3333-333333333333"
_PREMISE_1 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
_PREMISE_2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
_OVERLAY_TABLE = "provider_directory_address_overlay"


def _admin_url():
    raw = (
        os.getenv(_DSN_ENV)
        or os.getenv("NETWORK_REGISTRY_TEST_DSN")
        or os.getenv("HLTHPRT_DIRECTORY_ENTITIES_TEST_DSN")
    )
    if not raw:
        pytest.skip(f"set {_DSN_ENV} to run overlay partitioning PostgreSQL tests")
    url = make_url(raw)
    if url.host not in {"localhost", "127.0.0.1"} or not url.drivername.startswith("postgresql"):
        pytest.fail("overlay partitioning PostgreSQL tests require a local PostgreSQL URL")
    return url.set(database="postgres")


def _support_schema_ddl(schema: str) -> tuple[str, ...]:
    return (
        f'CREATE SCHEMA "{schema}"',
        f'CREATE TABLE "{schema}".address_alias_state_v1 '
        "(singleton boolean PRIMARY KEY, schema_version smallint NOT NULL, "
        "active_ruleset_version smallint NOT NULL, generation bigint NOT NULL)",
        f'INSERT INTO "{schema}".address_alias_state_v1 VALUES (true, 2, 1, 1)',
        f'CREATE TABLE "{schema}".address_alias_artifact_state_v1 '
        "(artifact_name text PRIMARY KEY, generation bigint NOT NULL, updated_at timestamptz NOT NULL)",
        f"INSERT INTO \"{schema}\".address_alias_artifact_state_v1 VALUES ('{_OVERLAY_TABLE}', 1, clock_timestamp())",
        f'CREATE TABLE "{schema}".address_archive_v2 '
        "(address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid, lat numeric, long numeric, "
        "first_line varchar, second_line varchar, city_name varchar, state_name varchar, "
        "postal_code varchar, country_code varchar)",
        f'CREATE TABLE "{schema}".address_alias_v1 '
        "(source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL, "
        "alias_kind text NOT NULL, revoked_at timestamptz)",
    )


@asynccontextmanager
async def _temp_db(schema: str = "mrf"):
    """Provision and tear down a UUID-owned local database and reader role."""
    admin_url = _admin_url()
    db_name = f"hc_ovl_part_{uuid4().hex[:16]}"
    assert re.fullmatch(r"hc_ovl_part_[0-9a-f]{16}", db_name)
    reader_role = f"ovl_ro_{uuid4().hex[:12]}"
    admin_conn = await asyncpg.connect(admin_url.set(drivername="postgresql").render_as_string(hide_password=False))
    test_url = admin_url.set(drivername="postgresql+asyncpg", database=db_name)
    engine = None
    try:
        await admin_conn.execute(f'CREATE DATABASE "{db_name}"')
        await admin_conn.execute(f'CREATE ROLE "{reader_role}" NOLOGIN')
        engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
        database = Database()
        database.engine = engine
        database.session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as connection:
            for statement in _support_schema_ddl(schema):
                await connection.execute(text(statement))
            await connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{reader_role}"'))
        yield database, test_url, schema, reader_role, admin_conn
    finally:
        if engine is not None:
            await engine.dispose()
        await admin_conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{reader_role}"')
        await admin_conn.close()


def _overlay_row(
    source_id: str,
    resource_type: str,
    resource_id: str,
    npi: int,
    address_key: str,
    *,
    overrides: dict | None = None,
) -> dict:
    extra = overrides or {}
    location_id = str(extra.get("loc_id", "loc_1"))
    record_id = (
        f"provider_directory_fhir:{resource_type}:{source_id}:{resource_id}:{location_id}"
        if resource_type == "PractitionerRole"
        else f"provider_directory_fhir:{resource_type}:{source_id}:{resource_id}"
    )
    first_line = str(extra.get("first_line", "100 Main St"))
    phone = extra.get("phone", "5125550100")
    return {
        "source_record_id": record_id,
        "source_id": source_id,
        "last_seen_run_id": extra.get("run_id", "run_1"),
        "resource_type": resource_type,
        "resource_id": resource_id,
        "npi": npi,
        "address_key": address_key,
        "premise_key": extra.get("premise_key", _PREMISE_1),
        "first_line": first_line,
        "second_line": None,
        "city_name": "Austin",
        "state_name": "TX",
        "state_code": "TX",
        "postal_code": "78701",
        "country_code": "US",
        "telephone_number": phone,
        "fax_number": None,
        "phone_number": phone,
        "fax_number_digits": None,
        "lat": None,
        "long": None,
        "formatted_address": f"{first_line}, Austin, TX 78701",
        "formatted_address_version": 1,
        "formatted_address_source": "synthetic",
        "address_precision": "street",
        "source_updated_at": datetime(2026, 12, 1, 0, 0, 0),
        "published_at": datetime(2026, 12, 1, 0, 0, 0),
        "member_record_ids": extra.get("member_ids"),
    }


async def _insert_overlay_rows(db: Database, table_ref: str, rows: list[dict]) -> None:
    columns = list(fhir._provider_directory_address_overlay_columns())
    column_sql = ", ".join(columns)
    value_sql = ", ".join(f":{column}" for column in columns)
    for row_data in rows:
        await db.status(f"INSERT INTO {table_ref} ({column_sql}) VALUES ({value_sql});", **row_data)


async def _create_partitioned_parent(mod, db: Database, schema: str, table_name: str) -> str:
    table_ref = mod._qt(schema, table_name)
    await db.status(part.create_partitioned_overlay_parent_sql(schema, table_name, mod))
    for statement in part.overlay_partition_index_statements(mod, schema, table_name, if_not_exists=False):
        await db.status(statement)
    return table_ref


async def _verify_zero_scan_attach(mod, db: Database, raw_conn, schema: str, parent: str, leaf_name: str, bounds):
    parent_ref = mod._qt(schema, parent)
    leaf_ref = mod._qt(schema, leaf_name)
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, leaf_name, parent))
    await _insert_overlay_rows(
        db, leaf_ref, [_overlay_row(bounds[0], "Organization", f"org_{leaf_name}", 1234567890, _ADDR_1)]
    )
    await part._add_and_validate_leaf_check(mod, schema, leaf_name, bounds)
    for statement in part.overlay_partition_index_statements(mod, schema, leaf_name, if_not_exists=False):
        await db.status(statement)
    await part.assert_leaf_indexes_match_parent(mod, schema, parent, leaf_name)
    index_query = (
        "SELECT c.relname, c.relfilenode FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid "
        "WHERE i.indrelid = to_regclass($1) ORDER BY c.relname"
    )
    filenode_by_index_before = {
        entry["relname"]: entry["relfilenode"] for entry in await raw_conn.fetch(index_query, leaf_ref)
    }
    notices: list[str] = []
    raw_conn.add_log_listener(lambda _conn, message: notices.append(str(message.message)))
    await raw_conn.execute("SET client_min_messages = DEBUG1")
    await raw_conn.execute(
        f"ALTER TABLE {parent_ref} ATTACH PARTITION {leaf_ref} "
        f"FOR VALUES IN ({part.format_list_bound_values_sql(bounds)});"
    )
    filenode_by_index_after = {
        entry["relname"]: entry["relfilenode"] for entry in await raw_conn.fetch(index_query, leaf_ref)
    }
    assert filenode_by_index_before == filenode_by_index_after and len(filenode_by_index_after) == 7
    assert any("implied by existing constraints" in notice for notice in notices), notices
    assert not any("verifying table" in notice for notice in notices), notices


@pytest_asyncio.fixture
async def patched_fhir(monkeypatch):
    async with _temp_db("mrf") as fixture_values:
        database = fixture_values[0]
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", fixture_values[2])
        yield (fhir, *fixture_values)


async def test_exact_index_signatures_and_zero_scan_attach_proof(patched_fhir):
    """Verify exact 7-index catalog signatures and zero-scan ATTACH up to 100 special values."""
    mod, db, test_url, schema, _reader_role, _admin_conn = patched_fhir
    parent_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    assert await part.has_exact_partitioned_overlay_indexes(mod, parent_ref) is True
    tricky_sources = [
        "src'quote",
        "src:colon",
        "src,comma",
        "src space",
        "src_café",
        *[f"src_{i:03d}" for i in range(95)],
    ]
    raw_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        await _verify_zero_scan_attach(mod, db, raw_conn, schema, _OVERLAY_TABLE, "leaf_one", ("solo_src",))
        await _verify_zero_scan_attach(
            mod, db, raw_conn, schema, _OVERLAY_TABLE, "leaf_100", tuple(sorted(tricky_sources))
        )
    finally:
        await raw_conn.close()


async def test_negative_controls_index_unlogged_stale_bounds_and_rollback_refusal(patched_fhir):
    """Reject bad leaf indexes, UNLOGGED leaves, stale cutover bounds, and revision-mismatched rollbacks."""
    mod, db, _test_url, schema, _reader_role, _admin_conn = patched_fhir
    parent_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    bad_leaf = "leaf_bad_idx"
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, bad_leaf, _OVERLAY_TABLE))
    for statement in part.overlay_partition_index_statements(mod, schema, bad_leaf, if_not_exists=False):
        patched = (
            statement.replace(" AND phone_number::text <> ''::text", "") if "phone_idx" in statement else statement
        )
        await db.status(patched)
    with pytest.raises(RuntimeError, match="overlay_leaf_index_signature_mismatch"):
        await part.assert_leaf_indexes_match_parent(mod, schema, _OVERLAY_TABLE, bad_leaf)
    unlog_leaf = "leaf_unlogged"
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, unlog_leaf, _OVERLAY_TABLE, unlogged=True))
    await part._add_and_validate_leaf_check(mod, schema, unlog_leaf, ("u_src",))
    for statement in part.overlay_partition_index_statements(mod, schema, unlog_leaf, if_not_exists=False):
        await db.status(statement)
    await db.status(f"ALTER TABLE {parent_ref} ATTACH PARTITION {mod._qt(schema, unlog_leaf)} FOR VALUES IN ('u_src');")
    with pytest.raises(RuntimeError, match="non-LOGGED"):
        await overlay_stage_ops.assert_partitioned_relation_logged(mod, schema, _OVERLAY_TABLE)
    assert await part.set_partitioned_leaves_logged(mod, schema, _OVERLAY_TABLE) == 1
    await overlay_stage_ops.assert_partitioned_relation_logged(mod, schema, _OVERLAY_TABLE)
    stale_plan = part.OverlayPartitionSwapPlan("cand_none", (("leaf_other", ("x",)),), ())
    stale_stage = mod.ProviderDirectoryPreparedArtifactStage(
        schema, "cand_none", _OVERLAY_TABLE, lambda *_args: None, partition_swap_plan=stale_plan
    )
    with pytest.raises(mod.ProviderDirectoryArtifactBuildStale, match="partition_bounds_changed"):
        await part.install_partition_swap_stage(mod, stale_stage)
    await db.status(f'CREATE TABLE "{schema}"."rb_tbl" (LIKE {parent_ref} INCLUDING DEFAULTS INCLUDING CONSTRAINTS);')
    with pytest.raises(RuntimeError, match="address_overlay_rollback_refused_revision_changed"):
        await overlay_verify.rollback_address_overlay_stage(
            mod, schema, "rb_tbl", expected_publication_revision=(99, "2026-01-01T00:00:00+00:00")
        )


async def test_cross_leaf_identical_ctid_premise_dedupe_and_alias_rewrite(patched_fhir):
    """Ensure dedupe, premise backfill, fallback alias rewrite, and parallel fast-path use (tableoid, ctid)."""
    mod, db, _test_url, schema, _reader_role, _admin_conn = patched_fhir
    parent_ref = mod._qt(schema, _OVERLAY_TABLE)
    await db.status(part.create_partitioned_overlay_parent_sql(schema, _OVERLAY_TABLE, mod))
    for source_id, address_key in (("src_a", _ADDR_1), ("src_b", _ADDR_2)):
        leaf_ref = mod._qt(schema, f"leaf_{source_id}")
        await db.status(part.create_overlay_leaf_like_sql(mod, schema, f"leaf_{source_id}", _OVERLAY_TABLE))
        seed_rows = [
            _overlay_row(source_id, "Organization", "org_1", 1000000001, address_key, overrides={"premise_key": None})
        ]
        if source_id == "src_b":
            seed_rows.append(
                _overlay_row(
                    source_id,
                    "Organization",
                    "org_1",
                    1000000001,
                    address_key,
                    overrides={"premise_key": None, "run_id": "run_2"},
                )
            )
        await _insert_overlay_rows(db, leaf_ref, seed_rows)
        await db.status(f"ALTER TABLE {parent_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ('{source_id}');")
    ctids = await db.all(f"SELECT source_id, ctid::text FROM {parent_ref} ORDER BY source_id, ctid;")
    assert ctids[0][1] == ctids[1][1] == "(0,1)"
    await db.status(
        f'INSERT INTO "{schema}".address_archive_v2 (address_key, premise_key, merged_into) '
        f"VALUES ('{_ADDR_1}', '{_PREMISE_1}', NULL), ('{_ADDR_2}', '{_PREMISE_2}', NULL), ('{_ADDR_3}', '{_PREMISE_2}', NULL)"
    )
    await db.status(
        f'INSERT INTO "{schema}".address_alias_v1 (source_address_key, target_address_key, alias_kind) '
        f"VALUES ('{_ADDR_1}', '{_ADDR_3}', 'exact')"
    )
    assert await mod._dedupe_address_overlay_stage(parent_ref) == 1
    await mod._backfill_address_overlay_stage_premise_keys(schema, parent_ref)
    assert dict(await db.all(f"SELECT source_id, premise_key::text FROM {parent_ref};")) == {
        "src_a": _PREMISE_1,
        "src_b": _PREMISE_2,
    }
    materialized, residual = await alias_fast.rewrite_address_overlay_alias_rows(
        mod, parent_ref, f'"{schema}".address_alias_v1', f'"{schema}".address_archive_v2', schema=schema
    )
    assert (materialized, residual) == (1, 0)
    await _verify_parallel_alias_fast_tid_update(mod, db, schema, parent_ref)


async def _verify_parallel_alias_fast_tid_update(mod, db: Database, schema: str, parent_ref: str) -> None:
    """Verify parallel fast-path tid update targets exact (tableoid, ctid) even with equal address_key."""
    del mod
    await db.status(f"UPDATE {parent_ref} SET address_key = '{_ADDR_1}'::uuid WHERE source_id IN ('src_a', 'src_b');")
    val_ref = f'"{schema}"."alias_val_tmp"'
    await db.status(
        f"CREATE UNLOGGED TABLE {val_ref} AS "
        f"SELECT ARRAY[p.tableoid]::oid[] AS row_tableoids, ARRAY[p.ctid]::tid[] AS row_tids, "
        f"'{_ADDR_1}'::uuid AS source_address_key, '{_ADDR_3}'::uuid AS address_key, "
        "NULL::uuid AS premise_key, NULL::numeric AS lat, NULL::numeric AS long "
        f"FROM {parent_ref} AS p WHERE p.source_id = 'src_a';"
    )
    await db.status(alias_fast._tid_update_sql(parent_ref, val_ref, "address_key = target.address_key"))
    assert dict(await db.all(f"SELECT source_id, address_key::text FROM {parent_ref};")) == {
        "src_a": _ADDR_3,
        "src_b": _ADDR_1,
    }


async def _verify_recovery_and_compact(mod, db: Database, schema: str, reader_role: str, table_ref: str) -> None:
    await db.status(f'CREATE TABLE "{schema}".entity_address_unified (marker text PRIMARY KEY)')
    await db.status(f"INSERT INTO \"{schema}\".entity_address_unified VALUES ('ok')")
    async with db.transaction():
        native_before = (await recovery_receipts.catalog(db, schema, (_OVERLAY_TABLE,)))[_OVERLAY_TABLE]
        expected_receipt_map = {"native": native_before, "rows": 3, "data_sha256": "a" * 64}
        retained = await recovery_receipts.retain(db, schema, expected_receipt_map, generation="gen1")
        retained_name = retained["relation"]
        actual_after = (await recovery_receipts.catalog(db, schema, (retained_name,)))[retained_name]
        unused_identity: Any = None
        prepared = recovery_receipts.PreparedRelation(
            unused_identity,
            unused_identity,
            unused_identity,
            schema,
            recovery_receipts.encoded({"native": actual_after, "rows": 3, "data_sha256": "a" * 64}),
            0.0,
            0,
            0,
        )
        await recovery_receipts.restore(db, schema, expected_receipt_map, prepared=prepared)
    restored_names = {
        str(entry[0])
        for entry in await db.all(
            "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid = to_regclass(:rel)",
            rel=table_ref,
        )
    }
    assert restored_names == {f"{_OVERLAY_TABLE}_{suffix}" for suffix in part.OVERLAY_PARTITION_INDEX_SUFFIXES}
    compact_res = await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_cmp")
    assert compact_res["published"] is True and compact_res["rows"] == 3
    assert await mod._provider_directory_relation_attribute(schema, _OVERLAY_TABLE, "relkind") == "p"
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{table_ref}', 'SELECT');") is True


async def test_full_migration_compact_recovery_and_pruned_export(patched_fhir):
    """Migrate heap to partitioned with parent-only grants, pruned export, recovery, and compaction."""
    mod, db, test_url, schema, reader_role, _admin_conn = patched_fhir
    table_ref = mod._qt(schema, _OVERLAY_TABLE)
    heap_sql = part.create_partitioned_overlay_parent_sql(schema, _OVERLAY_TABLE, mod).replace(
        " PARTITION BY LIST (source_id)", ""
    )
    await db.status(heap_sql)
    for statement in part.overlay_partition_index_statements(mod, schema, _OVERLAY_TABLE, if_not_exists=False):
        await db.status(statement)
    await db.status(f'GRANT SELECT ON TABLE {table_ref} TO "{reader_role}";')
    seed_rows = [
        _overlay_row("src_alpha", "PractitionerRole", "r1", 1111111111, _ADDR_1),
        _overlay_row("src_alpha", "Organization", "o1", 1111111111, _ADDR_1),
        _overlay_row("src_beta", "PractitionerRole", "r2", 2222222222, _ADDR_2),
    ]
    await _insert_overlay_rows(db, table_ref, seed_rows)
    migration = await overlay_rekey.partition_provider_directory_address_overlay(
        mod, schema, retain_rollback=True, max_workers=2, run_id="run_mig"
    )
    assert migration["published"] is True and migration["rows"] == 3
    assert await mod._provider_directory_relation_attribute(schema, _OVERLAY_TABLE, "relkind") == "p"
    rollback_name = migration["post_swap_verification"]["retained_rollback_relation"]
    assert await mod._provider_directory_relation_attribute(schema, rollback_name, "relkind") == "r"
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{table_ref}', 'SELECT');") is True
    for leaf in await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE):
        assert (
            await db.scalar(
                f"SELECT has_table_privilege('{reader_role}', '{mod._qt(schema, leaf.leaf_name)}', 'SELECT');"
            )
            is False
        )
    await db.status(f"DROP TABLE {mod._qt(schema, rollback_name)};")
    raw_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        predicates = await parallel_io._partition_leaf_export_predicates(raw_conn, schema, _OVERLAY_TABLE, 4)
        assert all("overlay.source_id = ANY(" in predicate for predicate in predicates)
        live_leaves = await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE)
        assert len(live_leaves) >= 2
        explain_lines = [
            str(entry[0])
            for entry in await raw_conn.fetch(
                f"EXPLAIN SELECT source_record_id FROM {table_ref} AS overlay WHERE {predicates[0]}"
            )
        ]
        explain_text = "\n".join(explain_lines)
        scanned_leaves = [leaf.leaf_name for leaf in live_leaves if leaf.leaf_name in explain_text]
        assert len(scanned_leaves) < len(live_leaves), explain_lines
        assert any(
            "Subplans Removed" in line or leaf in explain_text for line in explain_lines for leaf in scanned_leaves
        ), explain_lines
        exported_ids = [
            entry["source_record_id"]
            for predicate in predicates
            for entry in await raw_conn.fetch(f"SELECT source_record_id FROM {table_ref} AS overlay WHERE {predicate}")
        ]
        assert sorted(exported_ids) == sorted(entry["source_record_id"] for entry in seed_rows)
    finally:
        await raw_conn.close()
    await _verify_recovery_and_compact(mod, db, schema, reader_role, table_ref)


async def _prepare_candidate_swap_parent(mod, db: Database, schema: str, owner_run_id: str, bounds, rows: list[dict]):
    candidate_parent = mod._address_overlay_stage_table_name(owner_run_id)
    candidate_leaf = mod._address_overlay_stage_table_name(owner_run_id)
    await _create_partitioned_parent(mod, db, schema, candidate_parent)
    await part._rehearse_and_attach_leaf(
        mod, schema, candidate_parent, candidate_leaf, bounds, lambda ref: _insert_overlay_rows(db, ref, rows)
    )
    return candidate_parent, candidate_leaf


async def _seed_bucket0_leaf(mod, db: Database, schema: str, table_ref: str) -> tuple[str, tuple[str, ...], str, str]:
    bucket_src_1 = next(f"s_{i}" for i in range(200) if part.overlay_hash_bucket(f"s_{i}") == 0)
    bucket_src_2 = next(
        f"s_{i}" for i in range(200) if part.overlay_hash_bucket(f"s_{i}") == 0 and f"s_{i}" != bucket_src_1
    )
    bounds = tuple(sorted((bucket_src_1, bucket_src_2)))
    seed_leaf = part.make_bucket_leaf_name(0, 0, "seed0001")
    seed_ref = mod._qt(schema, seed_leaf)
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, seed_leaf, _OVERLAY_TABLE))
    await _insert_overlay_rows(
        db,
        seed_ref,
        [
            _overlay_row(bucket_src_1, "PractitionerRole", "r1", 1000000001, _ADDR_1),
            _overlay_row(bucket_src_1, "Organization", "o1", 1000000001, _ADDR_1),
            _overlay_row(bucket_src_2, "Organization", "o2", 1000000002, _ADDR_2),
        ],
    )
    await part._add_and_validate_leaf_check(mod, schema, seed_leaf, bounds)
    for statement in part.overlay_partition_index_statements(mod, schema, seed_leaf, if_not_exists=False):
        await db.status(statement)
    await db.status(
        f"ALTER TABLE {table_ref} ATTACH PARTITION {seed_ref} FOR VALUES IN ({part.format_list_bound_values_sql(bounds)});"
    )
    return seed_leaf, bounds, bucket_src_1, bucket_src_2


async def test_scoped_swap_empty_root_and_55p03_retry(patched_fhir):
    """Exercise partial swap with 55P03 retry, retirement to 0-leaf root, and re-add onto 0-leaf root."""
    mod, db, test_url, schema, _reader_role, _admin_conn = patched_fhir
    table_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    seed_leaf, bounds, bucket_src_1, bucket_src_2 = await _seed_bucket0_leaf(mod, db, schema, table_ref)
    cand_parent, cand_leaf = await _prepare_candidate_swap_parent(
        mod,
        db,
        schema,
        "run_swap",
        bounds,
        [
            _overlay_row(bucket_src_1, "Organization", "o1", 1000000001, _ADDR_1),
            _overlay_row(bucket_src_1, "PractitionerRole", "r1_new", 1000000001, _ADDR_3),
            _overlay_row(bucket_src_2, "Organization", "o2", 1000000002, _ADDR_2),
        ],
    )
    final_leaf = part.make_bucket_leaf_name(0, 0, "next0002")
    swap_plan = part.OverlayPartitionSwapPlan(
        cand_parent,
        ((seed_leaf, bounds),),
        (
            part.OverlayPartitionSwapSlot(
                "b00",
                seed_leaf,
                bounds,
                cand_leaf,
                bounds,
                final_leaf,
                mod._address_overlay_stage_table_name("run_swap"),
            ),
        ),
    )
    blocker = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        tx = blocker.transaction()
        await tx.start()
        await blocker.execute(f"LOCK TABLE ONLY {table_ref} IN ACCESS SHARE MODE;")
        releaser = asyncio.create_task(_release_lock_after_delay(tx))
        await mod._swap_address_overlay_stage(
            schema, cand_parent, mod._qt(schema, cand_parent), table_ref, None, partition_swap_plan=swap_plan
        )
        await releaser
    finally:
        await blocker.close()
    assert await part.post_commit_partition_swap_cleanup(mod, schema, _OVERLAY_TABLE, swap_plan) == {
        "removed": 1,
        "busy": 0,
    }
    assert sorted(entry[0] for entry in await db.all(f"SELECT resource_id FROM {table_ref};")) == ["o1", "o2", "r1_new"]
    await _verify_retire_and_readd_empty_root(mod, db, schema, table_ref, final_leaf, bounds, bucket_src_1)


async def _release_lock_after_delay(transaction) -> None:
    await asyncio.sleep(0.2)
    await transaction.commit()


async def _verify_retire_and_readd_empty_root(
    mod, db: Database, schema: str, table_ref: str, live_leaf: str, bounds, source_id: str
) -> None:
    retire_name = mod._address_overlay_stage_table_name("run_retire")
    await _create_partitioned_parent(mod, db, schema, retire_name)
    retire_plan = part.OverlayPartitionSwapPlan(
        retire_name,
        ((live_leaf, bounds),),
        (
            part.OverlayPartitionSwapSlot(
                "b00", live_leaf, bounds, None, (), None, mod._address_overlay_stage_table_name("run_retire")
            ),
        ),
    )
    await mod._swap_address_overlay_stage(
        schema, retire_name, mod._qt(schema, retire_name), table_ref, None, partition_swap_plan=retire_plan
    )
    assert await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE) == ()
    await part.post_commit_partition_swap_cleanup(mod, schema, _OVERLAY_TABLE, retire_plan)
    readd_parent, readd_leaf = await _prepare_candidate_swap_parent(
        mod,
        db,
        schema,
        "run_readd",
        (source_id,),
        [_overlay_row(source_id, "Organization", "o_readd", 1000000009, _ADDR_1)],
    )
    readd_plan = part.OverlayPartitionSwapPlan(
        readd_parent,
        (),
        (
            part.OverlayPartitionSwapSlot(
                "b00", None, (), readd_leaf, (source_id,), part.make_bucket_leaf_name(0, 0, "readd003"), None
            ),
        ),
    )
    await mod._swap_address_overlay_stage(
        schema, readd_parent, mod._qt(schema, readd_parent), table_ref, None, partition_swap_plan=readd_plan
    )
    assert int(await db.scalar(f"SELECT count(*) FROM {table_ref};")) == 1
    assert await part.has_exact_partitioned_overlay_indexes(mod, table_ref) is True


async def _seed_partial_swap_mocks(monkeypatch, mod, db, delta_rows_to_insert):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from process import provider_directory_address_batch as overlay_batch
    from process import provider_directory_address_overlay_archive as overlay_archive

    @asynccontextmanager
    async def _noop_scope(*_args, **_kwargs):
        yield

    async def fake_insert(schema_name, table_name, _run_id, _source_ids, _params, _components):
        await _insert_overlay_rows(db, mod._qt(schema_name, table_name), delta_rows_to_insert)
        return {"practitioner_role": len(delta_rows_to_insert)}, {"practitioner_role": 0.0}

    monkeypatch.setattr(overlay_batch, "archive_scope", _noop_scope)
    monkeypatch.setattr(overlay_batch, "scope", _noop_scope)
    monkeypatch.setattr(overlay_archive, "archive_missing", AsyncMock(return_value={}))
    monkeypatch.setattr(mod, "_insert_address_overlay_components", fake_insert)
    monkeypatch.setattr(mod, "_normalize_address_overlay_stage_countries", AsyncMock(return_value=0))
    monkeypatch.setattr(mod, "_materialize_address_overlay_aliases", AsyncMock(return_value={}))
    monkeypatch.setattr(mod, "_hydrate_address_overlay_stage_from_archive", AsyncMock(return_value={}))
    monkeypatch.setattr(mod, "_dedupe_address_overlay_stage", AsyncMock(return_value=0))


async def test_scoped_swap_builder_partial_refresh_and_default_grant_clearing(patched_fhir, monkeypatch):
    """Run build_scoped_partition_swap_stage end-to-end with partial refresh and default GRANT SELECT."""
    mod, db, _test_url, schema, reader_role, _admin_conn = patched_fhir
    table_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    _seed_leaf, bounds, bucket_src_1, bucket_src_2 = await _seed_bucket0_leaf(mod, db, schema, table_ref)
    await db.status(f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema}" GRANT SELECT ON TABLES TO "{reader_role}";')
    await _seed_partial_swap_mocks(
        monkeypatch, mod, db, [_overlay_row(bucket_src_1, "PractitionerRole", "r1_part", 1000000001, _ADDR_3)]
    )
    stage_metrics, swap_plan = await part.build_scoped_partition_swap_stage(
        mod,
        schema,
        owner_run_id="run_builder",
        run_id="run_builder",
        source_ids=[bucket_src_1],
        query_params={"source_ids": [bucket_src_1]},
        components=["practitioner_role"],
    )
    assert swap_plan.scoped_sources == (bucket_src_1,)
    assert stage_metrics["copied_existing"] == 2 and stage_metrics["swap_stage_rows"] == 3
    await mod._swap_address_overlay_stage(
        schema,
        swap_plan.candidate_parent,
        mod._qt(schema, swap_plan.candidate_parent),
        table_ref,
        None,
        partition_swap_plan=swap_plan,
    )
    cleanup_result = await part.post_commit_partition_swap_cleanup(mod, schema, _OVERLAY_TABLE, swap_plan)
    assert cleanup_result == {"removed": 1, "busy": 0}
    assert sorted(entry[0] for entry in await db.all(f"SELECT resource_id FROM {table_ref};")) == [
        "o1",
        "o2",
        "r1_part",
    ]
    for leaf in await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE):
        assert (
            await db.scalar(
                f"SELECT has_table_privilege('{reader_role}', '{mod._qt(schema, leaf.leaf_name)}', 'SELECT');"
            )
            is False
        )


async def _assert_partitioned_stage_layout_checks(mod, db: Database, schema: str, stage_table: str) -> None:
    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process.provider_directory_cms_preparation import OwnedRelation
    from process.provider_directory_relation_validation import capture_partitioned_overlay_stage_layout

    leaves_before = await part.read_live_overlay_partition_catalog(mod, schema, stage_table)
    assert leaves_before and all(leaf.relpersistence == "u" for leaf in leaves_before)
    stage_oid = await db.scalar("SELECT to_regclass(:rel)::oid::bigint;", rel=mod._qt(schema, stage_table))
    unlogged_layout = await capture_partitioned_overlay_stage_layout(
        mod, OwnedRelation(schema, stage_table, 0, "u"), stage_oid
    )
    assert unlogged_layout.relation_name == stage_table
    with pytest.raises(mod.ProviderDirectoryArtifactBuildStale, match="storage_shape_unsupported"):
        await capture_partitioned_overlay_stage_layout(mod, OwnedRelation(schema, stage_table, 0, "p"), stage_oid)
    await overlay_cutover.set_stage_logged_for_kind(mod, schema, stage_table)
    leaves_after = await part.read_live_overlay_partition_catalog(mod, schema, stage_table)
    assert leaves_after and all(leaf.relpersistence == "p" for leaf in leaves_after)
    logged_layout = await capture_partitioned_overlay_stage_layout(
        mod, OwnedRelation(schema, stage_table, 0, "p"), stage_oid
    )
    assert logged_layout.relation_name == stage_table
    first_leaf_ref = mod._qt(schema, leaves_after[0].leaf_name)
    await db.status(f"ALTER TABLE {first_leaf_ref} ADD CONSTRAINT bad_unval CHECK (source_id <> '') NOT VALID;")
    with pytest.raises(mod.ProviderDirectoryArtifactBuildStale, match="constraint_unvalidated"):
        await capture_partitioned_overlay_stage_layout(mod, OwnedRelation(schema, stage_table, 0, "p"), stage_oid)
    await db.status(f"ALTER TABLE {first_leaf_ref} DROP CONSTRAINT bad_unval;")
    await db.status(f"ALTER TABLE {first_leaf_ref} ENABLE ROW LEVEL SECURITY;")
    with pytest.raises(mod.ProviderDirectoryArtifactBuildStale, match="storage_shape_unsupported"):
        await capture_partitioned_overlay_stage_layout(mod, OwnedRelation(schema, stage_table, 0, "p"), stage_oid)


async def test_admitted_partitioned_rebuild_retires_heap_and_defers_log(patched_fhir, monkeypatch):
    """Admitted full rebuild registers external heap, defers SET LOGGED, retires heap, then logs leaves."""
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from process import provider_directory_address_overlay_cutover as overlay_cutover
    from process import provider_directory_cms_preparation as cms_prep

    mod, db, _test_url, schema, _reader_role, _admin_conn = patched_fhir
    table_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    events: list[tuple[str, str]] = []

    class _FakeAdmission:
        async def register_external_relation(self, _fhir, _schema, name):
            events.append(("register_external", name))

        async def assert_ready(self, _fhir, _schema):
            events.append(("assert_ready", _schema))

        async def retire_external_relation(self, _fhir, _schema, name):
            assert await db.scalar("SELECT to_regclass(:rel);", rel=mod._qt(schema, name)) is None
            events.append(("retire_external", name))

    @asynccontextmanager
    async def _noop_tx(_fhir):
        yield

    async def fake_capture(_fhir, _schema, name):
        events.append(("capture", name))

    async def fake_populate(_schema, _stage_table, stage_ref, *_args, **_kwargs):
        await _insert_overlay_rows(
            db, stage_ref, [_overlay_row("src_cms", "Organization", "o_cms", 1234567890, _ADDR_1)]
        )
        return {
            "stage_rows": 1,
            "inserted": 1,
            "inserted_by_component": {},
            "duplicates_removed": 0,
            "copied_existing": 0,
        }

    monkeypatch.setattr(mod, "_cleanup_orphan_address_overlay_stages", AsyncMock(return_value={}))
    monkeypatch.setattr(mod, "_populate_address_overlay_stage", fake_populate)
    monkeypatch.setattr(mod, "_prepare_provider_directory_artifact_stage", AsyncMock())
    monkeypatch.setattr(cms_prep, "active_nonprofile_sql_transaction", _noop_tx)
    monkeypatch.setattr(cms_prep, "capture_nonprofile_stage", fake_capture)
    active_var: Any = cms_prep._ACTIVE
    token = active_var.set(_FakeAdmission())
    try:
        request = overlay_cutover.OverlayStageBuildRequest(
            schema, "run_cms", ["src_cms"], None, table_ref, None, defer_cutover=True
        )
        _metrics, prepared_stage = await overlay_cutover.build_address_overlay_stage(mod, request)
    finally:
        active_var.reset(token)
    assert [step for step, _name in events] == ["register_external", "capture", "assert_ready", "retire_external"]
    assert await mod._provider_directory_relation_attribute(schema, prepared_stage.stage_table, "relkind") == "p"
    await _assert_partitioned_stage_layout_checks(mod, db, schema, prepared_stage.stage_table)


async def _seed_three_leaf_bucket_sources(mod, db: Database, schema: str) -> tuple[list[str], list[str]]:
    sources_by_bucket: dict[int, list[str]] = {idx: [] for idx in range(12)}
    for idx in range(60):
        candidate = f"src_p_{idx:03d}"
        sources_by_bucket[part.overlay_hash_bucket(candidate)].append(candidate)
    touched_sources = [sources_by_bucket[0][0], sources_by_bucket[1][0], sources_by_bucket[2][0]]
    untouched_sources = [
        sources_by_bucket[0][1],
        sources_by_bucket[1][1],
        sources_by_bucket[2][1],
        sources_by_bucket[3][0],
    ]
    seed_specs = [
        (0, sorted((touched_sources[0], untouched_sources[0]))),
        (1, sorted((touched_sources[1], untouched_sources[1]))),
        (2, sorted((touched_sources[2], untouched_sources[2]))),
        (3, (untouched_sources[3],)),
    ]
    for bucket_idx, bounds in seed_specs:
        leaf_name = part.make_bucket_leaf_name(bucket_idx, 0, "seed3")
        seed_rows = [_overlay_row(src, "Organization", f"old_{src}", 1000000001, _ADDR_1) for src in bounds]
        await part._rehearse_and_attach_leaf(
            mod,
            schema,
            _OVERLAY_TABLE,
            leaf_name,
            bounds,
            lambda ref, batch=seed_rows: _insert_overlay_rows(db, ref, batch),
        )
    return touched_sources, untouched_sources


async def test_parallel_three_leaf_scoped_swap_pre_detaches_and_analyzes_parent(patched_fhir, monkeypatch):
    """Build 3 replacement leaves concurrently with pre-detachment, parallel indexes, and ANALYZE ONLY."""
    mod, db, _test_url, schema, _reader_role, _admin_conn = patched_fhir
    table_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    touched_sources, untouched_sources = await _seed_three_leaf_bucket_sources(mod, db, schema)
    delta_rows = [_overlay_row(src, "PractitionerRole", f"new_{src}", 2000000001, _ADDR_2) for src in touched_sources]
    await _seed_partial_swap_mocks(monkeypatch, mod, db, delta_rows)
    stage_metrics, swap_plan = await part.build_scoped_partition_swap_stage(
        mod,
        schema,
        owner_run_id="run_par3",
        run_id="run_par3",
        source_ids=touched_sources,
        query_params={"source_ids": touched_sources},
        components=list(mod.ADDRESS_OVERLAY_COMPONENTS),
    )
    assert swap_plan.leaves_pre_detached is True
    assert len(swap_plan.slots) == 3
    assert stage_metrics["copied_existing"] == 3 and stage_metrics["swap_stage_rows"] == 6
    cand_ref = mod._qt(schema, swap_plan.candidate_parent)
    assert int(await db.scalar(f"SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass('{cand_ref}');")) == 0
    await mod._swap_address_overlay_stage(
        schema, swap_plan.candidate_parent, cand_ref, table_ref, None, partition_swap_plan=swap_plan
    )
    assert await part.post_commit_partition_swap_cleanup(mod, schema, _OVERLAY_TABLE, swap_plan) == {
        "removed": 3,
        "busy": 0,
    }
    assert await db.scalar("SELECT to_regclass(:rel);", rel=cand_ref) is None
    expected_ids = sorted([f"new_{src}" for src in touched_sources] + [f"old_{src}" for src in untouched_sources])
    assert sorted(entry[0] for entry in await db.all(f"SELECT resource_id FROM {table_ref};")) == expected_ids
    for leaf in await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE):
        await part.assert_leaf_indexes_match_parent(mod, schema, _OVERLAY_TABLE, leaf.leaf_name)
    stat_count_sql = "SELECT count(*) FROM pg_stats WHERE schemaname = :schema AND tablename = :tbl;"
    assert int(await db.scalar(stat_count_sql, schema=schema, tbl=_OVERLAY_TABLE) or 0) > 0


async def _seed_wave1_leaves(mod, db: Database, schema: str) -> tuple[str, str, str]:
    el_src = "src_elephant_w1"
    b_src_a, b_src_b = "src_b_a_w1", "src_b_b_w1"
    await part._rehearse_and_attach_leaf(
        mod,
        schema,
        _OVERLAY_TABLE,
        part.make_elephant_leaf_name(el_src, "w1s"),
        (el_src,),
        lambda ref: _insert_overlay_rows(
            db, ref, [_overlay_row(el_src, "Organization", "el_old", 1000000001, _ADDR_1)]
        ),
    )
    bucket_leaf = part.make_bucket_leaf_name(part.overlay_hash_bucket(b_src_a), 0, "w1s")
    await part._rehearse_and_attach_leaf(
        mod,
        schema,
        _OVERLAY_TABLE,
        bucket_leaf,
        sorted((b_src_a, b_src_b)),
        lambda ref: _insert_overlay_rows(
            db,
            ref,
            [
                _overlay_row(b_src_a, "Organization", "ba_old", 1000000002, _ADDR_1),
                _overlay_row(b_src_b, "Organization", "bb_old", 1000000003, _ADDR_1),
            ],
        ),
    )
    return el_src, b_src_a, b_src_b


async def _verify_dedupe_and_premise_pg(mod, db: Database, schema: str) -> None:
    d_parent = "wave1_dedupe_stage"
    d_ref = mod._qt(schema, d_parent)
    await db.status(part.create_partitioned_overlay_parent_sql(schema, d_parent, mod))
    for src, row_overrides in (
        (
            "src_a",
            [
                {"run_id": "run_1", "premise_key": _PREMISE_1, "source_updated_at": datetime(2026, 12, 3, 0, 0, 0)},
                {"run_id": "run_0", "premise_key": None, "source_updated_at": datetime(2026, 12, 1, 0, 0, 0)},
            ],
        ),
        (
            "src_b",
            [
                {"run_id": "run_1", "premise_key": _PREMISE_2, "source_updated_at": datetime(2026, 12, 1, 0, 0, 0)},
                {"run_id": "run_2", "premise_key": None, "source_updated_at": datetime(2026, 12, 2, 0, 0, 0)},
            ],
        ),
    ):
        leaf_ref = mod._qt(schema, f"d_leaf_{src}")
        await db.status(part.create_overlay_leaf_like_sql(mod, schema, f"d_leaf_{src}", d_parent))
        leaf_rows = [
            _overlay_row(
                src,
                "Organization",
                "shared_org",
                1000000001,
                _ADDR_1,
                overrides=override_fields,
            )
            for override_fields in row_overrides
        ]
        for row_data, override_fields in zip(leaf_rows, row_overrides, strict=True):
            row_data["source_record_id"] = "shared_key"
            row_data["source_updated_at"] = override_fields["source_updated_at"]
        await _insert_overlay_rows(db, leaf_ref, leaf_rows)
        await db.status(f"ALTER TABLE {d_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ('{src}');")
    assert await overlay_stage_ops.dedupe_stage_rows(mod, d_ref, source_ids=["src_a"]) == 1
    assert int(await db.scalar(f"SELECT count(*) FROM {d_ref} WHERE source_id = 'src_b';") or 0) == 2
    assert await overlay_stage_ops.dedupe_stage_rows(mod, d_ref) == 2
    assert await overlay_stage_ops.dedupe_stage_rows(mod, d_ref) == 0
    survivor = await db.first(f"SELECT source_id, last_seen_run_id, premise_key::text FROM {d_ref};")
    assert tuple(survivor) == ("src_a", "run_1", _PREMISE_1)
    await db.status(
        f'INSERT INTO "{schema}".address_archive_v2 (address_key, premise_key, merged_into) '
        f"VALUES ('{_ADDR_1}', '{_PREMISE_1}', NULL) ON CONFLICT (address_key) DO UPDATE SET premise_key = '{_PREMISE_1}', merged_into = NULL;"
    )
    assert await overlay_stage_ops.backfill_stage_premise_keys(mod, schema, d_ref) == 0
    await db.status(
        f"UPDATE \"{schema}\".address_archive_v2 SET premise_key = '{_PREMISE_2}' WHERE address_key = '{_ADDR_1}';"
    )
    assert await overlay_stage_ops.backfill_stage_premise_keys(mod, schema, d_ref) == 1
    assert await overlay_stage_ops.backfill_stage_premise_keys(mod, schema, d_ref) == 0
    await db.status(
        f"UPDATE \"{schema}\".address_archive_v2 SET merged_into = '{_ADDR_2}' WHERE address_key = '{_ADDR_1}';"
    )
    assert await overlay_stage_ops.backfill_stage_premise_keys(mod, schema, d_ref) == 1
    assert all(premise_row[0] is None for premise_row in await db.all(f"SELECT premise_key FROM {d_ref};"))


async def test_wave1_full_replace_delta_index_dedupe_premise(patched_fhir, monkeypatch):
    """Verify D1 skip, D2 delta index, D3 scoped/cross-leaf dedupe, and D4 premise backfill."""
    mod, db, _test_url, schema, _reader_role, _admin_conn = patched_fhir
    table_ref = await _create_partitioned_parent(mod, db, schema, _OVERLAY_TABLE)
    el_src, b_src_a, b_src_b = await _seed_wave1_leaves(mod, db, schema)
    monkeypatch.setattr(part, "OVERLAY_SCOPED_DELTA_INDEX_MIN_ROWS", 1)
    delta_rows = [
        _overlay_row(el_src, "PractitionerRole", "el_new", 2000000001, _ADDR_2),
        _overlay_row(b_src_a, "PractitionerRole", "ba_new", 2000000002, _ADDR_2),
    ]
    await _seed_partial_swap_mocks(monkeypatch, mod, db, delta_rows)
    stage_metrics, swap_plan = await part.build_scoped_partition_swap_stage(
        mod,
        schema,
        owner_run_id="run_w1",
        run_id="run_w1",
        source_ids=[el_src, b_src_a],
        query_params={"source_ids": [el_src, b_src_a]},
        components=list(mod.ADDRESS_OVERLAY_COMPONENTS),
    )
    assert stage_metrics["delta_source_indexed"] is True
    assert stage_metrics["copied_existing"] == 1
    assert stage_metrics["swap_stage_rows"] == 3
    cand_ref = mod._qt(schema, swap_plan.candidate_parent)
    await mod._swap_address_overlay_stage(
        schema, swap_plan.candidate_parent, cand_ref, table_ref, None, partition_swap_plan=swap_plan
    )
    assert await part.post_commit_partition_swap_cleanup(mod, schema, _OVERLAY_TABLE, swap_plan) == {
        "removed": 2,
        "busy": 0,
    }
    assert sorted(entry[0] for entry in await db.all(f"SELECT resource_id FROM {table_ref};")) == [
        "ba_new",
        "bb_old",
        "el_new",
    ]
    await _verify_dedupe_and_premise_pg(mod, db, schema)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL acceptance tests for partition-native overlay rekeying and deferred indexing."""

from __future__ import annotations

import asyncio
import importlib
import os
import re
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from db.connection import Database
from process import provider_directory_address_overlay_partitioning as part
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_rekey_native as rekey_native
from process import provider_directory_address_overlay_verify as overlay_verify
from process.control_cancel import ImportCancelledError
from tests.test_address_format_db import _load_migration
from tests.test_provider_directory_practitioner_address_overlay_db import _install_canonical_functions

fhir = importlib.import_module("process.provider_directory_fhir")
pytestmark = pytest.mark.asyncio

_DSN_ENV = "HLTHPRT_OVERLAY_PARTITION_TEST_DSN"
_OVERLAY_TABLE = "provider_directory_address_overlay"
_ADDR_1 = "11111111-1111-1111-1111-111111111111"
_ADDR_2 = "22222222-2222-2222-2222-222222222222"
_ADDR_3 = "33333333-3333-3333-3333-333333333333"
_PREMISE_1 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
_PREMISE_2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
_PINNED_TS = datetime(2026, 12, 10, 12, 0, 0)


def _admin_url():
    raw = (
        os.getenv(_DSN_ENV)
        or os.getenv("NETWORK_REGISTRY_TEST_DSN")
        or os.getenv("HLTHPRT_DIRECTORY_ENTITIES_TEST_DSN")
    )
    if not raw:
        pytest.skip(f"set {_DSN_ENV} to run partitioned overlay rekey PostgreSQL tests")
    url = make_url(raw)
    if url.host not in {"localhost", "127.0.0.1"} or not url.drivername.startswith("postgresql"):
        pytest.fail("partitioned overlay rekey PostgreSQL tests require a local PostgreSQL URL")
    return url.set(database="postgres")


def _support_schema_ddl(schema: str) -> tuple[str, ...]:
    return (
        f'CREATE SCHEMA "{schema}"',
        f'CREATE TABLE "{schema}".address_alias_state_v1 '
        "(singleton boolean PRIMARY KEY, schema_version smallint NOT NULL, "
        "active_ruleset_version smallint NOT NULL, generation bigint NOT NULL)",
        f'INSERT INTO "{schema}".address_alias_state_v1 VALUES (true, 2, 1, 4)',
        f'CREATE TABLE "{schema}".address_alias_artifact_state_v1 '
        "(artifact_name text PRIMARY KEY, generation bigint NOT NULL, updated_at timestamptz NOT NULL)",
        f"INSERT INTO \"{schema}\".address_alias_artifact_state_v1 VALUES ('{_OVERLAY_TABLE}', 4, clock_timestamp())",
        f'CREATE TABLE "{schema}".address_archive_v2 '
        "(address_key uuid PRIMARY KEY, identity_key text, premise_key uuid, merged_into uuid, lat numeric, long numeric, "
        "first_line varchar, second_line varchar, city_name varchar, state_name varchar, "
        "postal_code varchar, country_code varchar)",
        f'CREATE TABLE "{schema}".address_alias_v1 '
        "(source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL, "
        "source_identity_key text, target_identity_key text, "
        "alias_kind text NOT NULL, revoked_at timestamptz)",
    )


@asynccontextmanager
async def _temp_db(schema: str = "mrf"):
    admin_url = _admin_url()
    db_name = f"hc_ovl_prky_{uuid4().hex[:16]}"
    assert re.fullmatch(r"hc_ovl_prky_[0-9a-f]{16}", db_name)
    reader_role = f"ovl_ro_{uuid4().hex[:12]}"
    admin_conn = await asyncpg.connect(admin_url.set(drivername="postgresql").render_as_string(hide_password=False))
    test_url = admin_url.set(drivername="postgresql+asyncpg", database=db_name)
    engine = None
    try:
        await admin_conn.execute(f'CREATE DATABASE "{db_name}"')
        await admin_conn.execute(f'CREATE ROLE "{reader_role}" NOLOGIN')
        engine = create_async_engine(test_url, pool_size=4, max_overflow=1)
        database = Database()
        database.engine = engine
        database.session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as connection:
            for statement in _support_schema_ddl(schema):
                await connection.execute(text(statement))
            await connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{reader_role}"'))
        await _install_canonical_functions(database, schema)
        formatter = _load_migration()
        await database.status(formatter._humanize_component_function_sql(schema))
        await database.status(formatter._formatted_address_function_sql(schema))
        yield database, test_url, schema, reader_role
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


@pytest_asyncio.fixture
async def patched_fhir(monkeypatch):
    async with _temp_db("mrf") as fixture_values:
        database, _test_url, schema, _reader_role = fixture_values

        async def _stub_resolve_into_archive(
            staging_table: str,
            _field_map: dict,
            *,
            schema: str = schema,
            archive_table: str = "address_archive_v2",
            **_kwargs,
        ):
            staging_ref = fhir._qt(schema, staging_table)
            archive_ref = fhir._qt(schema, archive_table)
            inserted = fhir._coerce_rowcount(
                await database.status(
                    f"INSERT INTO {archive_ref} (address_key, premise_key, first_line, second_line, "
                    "city_name, state_name, postal_code, country_code) "
                    "SELECT DISTINCT overlay_address_key, NULL::uuid, first_line, second_line, "
                    "city_name, state_name, postal_code, country_code "
                    f"FROM {staging_ref} WHERE overlay_address_key IS NOT NULL "
                    "ON CONFLICT (address_key) DO NOTHING;"
                )
            )
            return SimpleNamespace(inserted=inserted, provenance_updates=0, reason_buckets={})

        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(fhir, "resolve_into_archive", _stub_resolve_into_archive)
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        yield (fhir, *fixture_values)


def _make_entry(
    source_id: str,
    resource_id: str,
    npi: int,
    address_key: str | None,
    *,
    overrides: dict | None = None,
) -> dict:
    extra = overrides or {}
    loc = str(extra.get("loc", "loc_1"))
    default_rec = f"provider_directory_fhir:PractitionerRole:{source_id}:{resource_id}:{loc}"
    return {
        "source_record_id": extra.get("source_record_id", default_rec),
        "source_id": source_id,
        "last_seen_run_id": extra.get("last_seen_run_id", "run_1"),
        "resource_type": extra.get("resource_type", "PractitionerRole"),
        "resource_id": resource_id,
        "npi": npi,
        "address_key": address_key,
        "premise_key": extra.get("premise_key", _PREMISE_1),
        "first_line": extra.get("first_line", "100 Main St"),
        "second_line": extra.get("second_line"),
        "city_name": extra.get("city_name", "Austin"),
        "state_name": extra.get("state_name", "TX"),
        "state_code": extra.get("state_code", "TX"),
        "postal_code": extra.get("postal_code", "78701"),
        "country_code": extra.get("country_code", "US"),
        "telephone_number": extra.get("telephone_number", "5125550100"),
        "fax_number": extra.get("fax_number"),
        "phone_number": extra.get("phone_number", "5125550100"),
        "fax_number_digits": extra.get("fax_number_digits"),
        "lat": extra.get("lat"),
        "long": extra.get("long"),
        "formatted_address": extra.get("formatted_address", "100 Main St, Austin, TX 78701"),
        "formatted_address_version": extra.get("formatted_address_version", 1),
        "formatted_address_source": extra.get("formatted_address_source", "synthetic"),
        "address_precision": extra.get("address_precision", "street"),
        "source_updated_at": extra.get("source_updated_at", datetime(2026, 12, 1, 0, 0, 0)),
        "published_at": extra.get("published_at", datetime(2026, 12, 2, 0, 0, 0)),
        "member_record_ids": extra.get("member_record_ids"),
    }


async def _insert_entries(db: Database, table_ref: str, entry_list: list[dict]) -> None:
    columns = list(fhir._provider_directory_address_overlay_columns())
    col_sql = ", ".join(columns)
    val_sql = ", ".join(f":{col}" for col in columns)
    for entry in entry_list:
        await db.status(f"INSERT INTO {table_ref} ({col_sql}) VALUES ({val_sql});", **entry)


async def _create_partitioned_overlay(
    mod,
    db: Database,
    schema: str,
    table_name: str,
    leaf_specs: list[tuple[str, tuple[str, ...], list[dict]]],
) -> str:
    parent_ref = mod._qt(schema, table_name)
    await db.status(part.create_partitioned_overlay_parent_sql(schema, table_name, mod))
    for statement in part.overlay_partition_index_statements(mod, schema, table_name, if_not_exists=False):
        await db.status(statement)
    for leaf_name, bounds, entry_list in leaf_specs:
        leaf_ref = mod._qt(schema, leaf_name)
        await db.status(part.create_overlay_leaf_like_sql(mod, schema, leaf_name, table_name))
        if entry_list:
            await _insert_entries(db, leaf_ref, entry_list)
        await part._add_and_validate_leaf_check(mod, schema, leaf_name, bounds)
        for statement in part.overlay_partition_index_statements(mod, schema, leaf_name, if_not_exists=False):
            await db.status(statement)
        bound_sql = part.format_list_bound_values_sql(bounds)
        await db.status(f"ALTER TABLE {parent_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ({bound_sql});")
    return parent_ref


def _converging_entries() -> tuple[list[dict], list[dict]]:
    r1 = "provider_directory_fhir:PractitionerRole:src_a:r1:loc_1"
    r2 = "provider_directory_fhir:PractitionerRole:src_a:r2:loc_1"
    r3 = "provider_directory_fhir:PractitionerRole:src_a:r3:loc_1"
    r4 = "provider_directory_fhir:PractitionerRole:src_a:r4:loc_1"
    first_entries = [
        _make_entry(
            "src_a",
            "r1",
            1001,
            _ADDR_1,
            overrides={
                "member_record_ids": [r1, r2],
                "first_line": "100 Main St",
                "formatted_address": "old fmt 1",
                "source_updated_at": datetime(2026, 12, 1),
                "published_at": datetime(2026, 12, 2),
                "lat": Decimal("30.2"),
            },
        ),
        _make_entry(
            "src_a",
            "r3",
            1001,
            _ADDR_2,
            overrides={
                "member_record_ids": [r3, r4],
                "first_line": "100 Main St",
                "formatted_address": "old fmt 2",
                "source_updated_at": datetime(2026, 12, 5),
                "published_at": datetime(2026, 12, 4),
                "lat": Decimal("30.20"),
            },
        ),
    ]
    second_entries = [
        _make_entry(
            "src_b",
            "b1",
            2001,
            _ADDR_3,
            overrides={"first_line": "500 Congress Ave", "city_name": "Austin"},
        )
    ]
    return first_entries, second_entries


async def _assert_bidirectional_except_all_empty(db: Database, left_sql: str, right_sql: str) -> None:
    left_minus = await db.all(f"({left_sql}) EXCEPT ALL ({right_sql});")
    right_minus = await db.all(f"({right_sql}) EXCEPT ALL ({left_sql});")
    assert left_minus == [] and right_minus == [], f"left={left_minus} right={right_minus}"


async def _assert_no_leaked_stages(db: Database, schema: str) -> None:
    leftover = await db.all(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{schema}' "
        "AND (tablename LIKE 'pd_addr_overlay_%' OR tablename LIKE 'provider_directory_address_overlay_stage_%')"
    )
    assert leftover == []


async def test_rekey_collision_split_matches_legacy_except_all(patched_fhir):
    """Converging old keys, identical CTIDs across leaves, and shared fallback timestamps match legacy SQL."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("leaf_a", ("src_a",), entries_a), ("leaf_b", ("src_b",), entries_b)]
    )
    archive_refs = (mod._qt(schema, "address_archive_v2"), mod._qt(schema, "address_alias_v1"))
    ts_sql = rekey_native._format_published_at_literal(_PINNED_TS)
    options_parent = rekey_native._RekeySqlOptions(
        batch_relation=None,
        archive_refs=archive_refs,
        source_bound_values=("src_a", "src_b"),
        include_tableoid=True,
        published_at_fallback_sql=ts_sql,
        exclude_null_address_key=False,
    )
    coll_ref = mod._qt(schema, "rekey_coll_parent")
    await db.status(rekey_native.rekey_colliding_tids_create_sql(mod, schema, coll_ref, parent_ref, options_parent))
    coll_count = int(await db.scalar(f"SELECT COUNT(*)::bigint FROM {coll_ref};") or 0)
    assert coll_count == 2
    fast_sql = rekey_native.rekey_non_colliding_select_sql(
        mod, schema, parent_ref, options_parent, colliding_ref=coll_ref
    )
    fallback_sql = rekey_native.rekey_fallback_select_sql(mod, schema, parent_ref, options_parent)
    await _assert_bidirectional_except_all_empty(db, fast_sql, fallback_sql)


async def test_null_incumbent_and_computed_null_reject_before_archive(patched_fhir, monkeypatch):
    """Partitioned NULL incumbents fail fast and computed NULL keys abort before archive_missing writes."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, _entries_b = _converging_entries()
    await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, [("leaf_a", ("src_a",), entries_a)])
    await db.status(f"ALTER TABLE {schema}.{_OVERLAY_TABLE} ALTER COLUMN address_key DROP NOT NULL;")
    await db.status(f"UPDATE {schema}.leaf_a SET address_key = NULL WHERE resource_id = 'r1';")
    with pytest.raises(RuntimeError, match="address_overlay_partitioned_rekey_null_incumbent_keys:1"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_rk_null_inc")

    await db.status(f"UPDATE {schema}.leaf_a SET address_key = '{_ADDR_1}'::uuid WHERE resource_id = 'r1';")
    await db.status(f"DROP FUNCTION {schema}.addr_key_v1(text,text,text,text,text,text);")
    await db.status(
        f"CREATE FUNCTION {schema}.addr_key_v1(text,text,text,text,text,text) "
        "RETURNS uuid LANGUAGE sql IMMUTABLE AS $$ SELECT NULL::uuid $$;"
    )
    archive_flags = [False]
    orig_archive = rekey_native.overlay_archive.archive_missing

    async def _track_archive(*args, **kwargs):
        archive_flags[0] = True
        return await orig_archive(*args, **kwargs)

    monkeypatch.setattr(mod.overlay_keys, "_native_location_batch", lambda _f: None)
    monkeypatch.setattr(rekey_native.overlay_archive, "archive_missing", _track_archive)
    with pytest.raises(RuntimeError, match="address_overlay_rekey_null_computed_address_keys_member_loss"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_rk_null_comp")
    assert archive_flags[0] is False
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {schema}.address_archive_v2;")) == 0
    await _assert_no_leaked_stages(db, schema)


async def test_exported_snapshot_freezes_archive_across_parallel_leaves(patched_fhir):
    """Parallel Phase 2 leaf CTAS reads identical archive coordinates under one exported snapshot."""
    mod, db, test_url, schema, _reader_role = patched_fhir
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, premise_key, lat, long) "
        f"VALUES ('{_ADDR_1}'::uuid, '{_PREMISE_1}'::uuid, 10.0, 20.0);"
    )
    parent_ref = await _create_partitioned_overlay(
        mod,
        db,
        schema,
        _OVERLAY_TABLE,
        [
            ("snap_a", ("src_a",), [_make_entry("src_a", "a1", 1, _ADDR_1)]),
            ("snap_b", ("src_b",), [_make_entry("src_b", "b1", 2, _ADDR_1)]),
        ],
    )
    mut_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        async with rekey_native._exported_rekey_snapshot(mod, parent_ref, enabled=True) as snapshot_id:
            assert snapshot_id is not None
            await mut_conn.execute(
                f"UPDATE {schema}.address_archive_v2 SET lat = 99.0 WHERE address_key = '{_ADDR_1}'::uuid;"
            )
            seen_lats: list[Decimal] = []
            for leaf_name in ("snap_a", "snap_b"):
                async with db.transaction():
                    await db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
                    await db.status(f"SET TRANSACTION SNAPSHOT '{snapshot_id}';")
                    lat_val = await db.scalar(
                        f"SELECT lat FROM {schema}.address_archive_v2 WHERE address_key = '{_ADDR_1}'::uuid;"
                    )
                    seen_lats.append(lat_val)
            assert seen_lats == [Decimal("10.0"), Decimal("10.0")]
    finally:
        await mut_conn.close()


async def test_partitioned_rekey_end_to_end_indexes_grants_and_empty_root(patched_fhir):
    """End-to-end partitioned rekey builds deferred ON ONLY indexes, preserves grants, and handles empty root."""
    mod, db, _test_url, schema, reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    await db.status(f'GRANT SELECT ON TABLE {parent_ref} TO "{reader_role}";')
    metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_e2e")
    assert metrics["published"] is True and metrics["partition_count"] == 2
    assert metrics["rows"] == 2 and metrics["expanded_member_rows"] == 5
    assert metrics["alias_candidates"] == 0 and metrics["aliases_materialized"] == 0
    assert metrics["post_swap_verification"]["candidate_content_verified"] is True
    assert await part.has_exact_partitioned_overlay_indexes(mod, parent_ref) is True
    live_leaves = await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE)
    await rekey_native._assert_parent_index_attachment_topology(
        mod, schema, _OVERLAY_TABLE, [leaf.leaf_name for leaf in live_leaves]
    )
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{parent_ref}', 'SELECT');") is True
    for leaf in live_leaves:
        leaf_ref = mod._qt(schema, leaf.leaf_name)
        assert leaf.relpersistence == "p"
        assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{leaf_ref}', 'SELECT');") is False
        relopts = await db.scalar("SELECT reloptions FROM pg_class WHERE oid = to_regclass(:rel);", rel=leaf_ref)
        assert not relopts or "autovacuum_enabled=false" not in relopts
    await _assert_no_leaked_stages(db, schema)

    await db.status(f"DROP TABLE {parent_ref} CASCADE;")
    await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, [])
    empty_metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_empty")
    assert empty_metrics["published"] is True and empty_metrics["rows"] == 0 and empty_metrics["partition_count"] == 0
    assert await part.has_exact_partitioned_overlay_indexes(mod, parent_ref) is True
    await rekey_native._assert_parent_index_attachment_topology(mod, schema, _OVERLAY_TABLE, [])


async def test_deferred_index_attach_preserves_filenodes(patched_fhir):
    """CREATE INDEX ON ONLY followed by ALTER INDEX ATTACH PARTITION keeps leaf index filenodes unchanged."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, _entries_b = _converging_entries()
    stage_name = "def_idx_parent"
    leaf_name = "def_idx_leaf"
    stage_ref = mod._qt(schema, stage_name)
    leaf_ref = mod._qt(schema, leaf_name)
    await db.status(part.create_partitioned_overlay_parent_sql(schema, stage_name, mod))
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, leaf_name, stage_name))
    await _insert_entries(db, leaf_ref, entries_a)
    await part._add_and_validate_leaf_check(mod, schema, leaf_name, ("src_a",))
    await db.status(f"ALTER TABLE {stage_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ('src_a');")
    for statement in part.overlay_partition_index_statements(mod, schema, leaf_name, if_not_exists=False):
        await db.status(statement)
    idx_sql = "SELECT c.relname, c.relfilenode FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid = to_regclass(:rel) ORDER BY c.relname;"
    before_map = {str(entry[0]): entry[1] for entry in await db.all(idx_sql, rel=leaf_ref)}
    parent_by_role = part.overlay_partition_index_statements_by_role(mod, schema, stage_name, only=True)
    for role, statement in parent_by_role.items():
        await db.status(statement)
        p_ref = mod._qt(schema, mod._address_overlay_index_name(stage_name, role))
        l_ref = mod._qt(schema, mod._address_overlay_index_name(leaf_name, role))
        await db.status(f"ALTER INDEX {p_ref} ATTACH PARTITION {l_ref};")
    after_map = {str(entry[0]): entry[1] for entry in await db.all(idx_sql, rel=leaf_ref)}
    assert before_map == after_map and len(after_map) == 7
    await rekey_native._assert_parent_index_attachment_topology(mod, schema, stage_name, [leaf_name])


async def test_stale_generation_rollback_and_candidate_mismatch_guard(patched_fhir, monkeypatch):
    """Rollback restores stale generation data and receipt; failed capture aborts before cutover."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    receipt_table = mod.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE
    await db.status(f"UPDATE {schema}.{receipt_table} SET generation = 3 WHERE artifact_name = '{_OVERLAY_TABLE}';")
    orig_oid = await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref)

    async def _fail_capture(*_args, **_kwargs):
        raise RuntimeError("transient_generation_read_error")

    orig_gen = mod._address_alias_artifact_generation
    monkeypatch.setattr(mod, "_address_alias_artifact_generation", _fail_capture)
    with pytest.raises(RuntimeError, match="transient_generation_read_error"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_cap_fail")
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    await _assert_no_leaked_stages(db, schema)

    monkeypatch.setattr(mod, "_address_alias_artifact_generation", orig_gen)

    async def _fail_post_swap(*_args, **_kwargs):
        raise RuntimeError("simulated_rekey_post_swap_fail")

    monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _fail_post_swap)
    with pytest.raises(RuntimeError, match="simulated_rekey_post_swap_fail"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_rb_gen3")
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    assert (
        int(
            await db.scalar(
                f"SELECT generation FROM {schema}.{receipt_table} WHERE artifact_name = '{_OVERLAY_TABLE}';"
            )
        )
        == 3
    )
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {parent_ref};")) == 3


async def test_post_swap_candidate_mismatch_triggers_rollback(patched_fhir, monkeypatch):
    """Post-swap verification detects drift between candidate and live on the single live scan."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    orig_oid = await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref)
    orig_verify = overlay_verify.verify_post_swap_against_rollback

    async def _tamper_candidate(*args, expected_candidate=None, **kwargs):
        tampered = (
            None
            if expected_candidate is None
            else overlay_verify.OverlayIntegrityBaseline(
                **{**expected_candidate.__dict__, "row_count": expected_candidate.row_count + 1}
            )
        )
        return await orig_verify(*args, expected_candidate=tampered, **kwargs)

    monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _tamper_candidate)
    with pytest.raises(RuntimeError, match="address_overlay_post_swap_candidate_mismatch"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_cand_drift")
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {parent_ref};")) == 3


async def test_pool_budgets_and_cancellation_unwrapping(patched_fhir, monkeypatch):
    """Snapshot exporter disables itself on pool_max<=4 and ImportCancelledError unwraps cleanly."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    cfg = rekey_native.configured_rekey_worker_settings(mod)
    with monkeypatch.context() as mp:
        for pool_cap, expected_snap, expected_workers in ((2, False, 1), (3, False, 1), (4, False, 1), (5, True, 2)):
            mp.setattr(overlay_verify, "_raw_pool_total_capacity", lambda _f, cap=pool_cap: cap)
            use_snap, workers = rekey_native.resolve_phase2_snapshot_workers(mod, cfg, 2, is_sequential=False)
            assert (use_snap, workers) == (expected_snap, expected_workers)

    cancel_counts = [0]

    async def _cancel_leaf() -> None:
        cancel_counts[0] += 1
        if cancel_counts[0] >= 1:
            raise ImportCancelledError("rekey_cancel_now")

    with pytest.raises(ImportCancelledError, match="rekey_cancel_now"):
        await overlay_rekey.rekey_provider_directory_address_overlay(
            mod, schema, run_id="run_prky_cancel", cancel_check=_cancel_leaf
        )
    await _assert_no_leaked_stages(db, schema)


async def test_alias_generation_fence_and_cross_leaf_multihop(patched_fhir, monkeypatch):
    """Alias generation drift aborts pre-archive and multi-hop alias chains fail globally."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    with pytest.raises(RuntimeError, match="address_overlay_rekey_alias_generation_changed"):
        await rekey_native._materialize_partitioned_rekey_aliases(
            mod, schema, f"{schema}.{_OVERLAY_TABLE}", expected_generation=999, is_sequential=False
        )
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, premise_key) VALUES "
        f"('{_ADDR_1}'::uuid, '{_PREMISE_1}'::uuid), ('{_ADDR_2}'::uuid, '{_PREMISE_2}'::uuid), ('{_ADDR_3}'::uuid, '{_PREMISE_1}'::uuid);"
    )
    await db.status(
        f"INSERT INTO {schema}.address_alias_v1 (source_address_key, target_address_key, alias_kind) VALUES "
        f"('{_ADDR_1}'::uuid, '{_ADDR_2}'::uuid, 'canonical'), ('{_ADDR_2}'::uuid, '{_ADDR_3}'::uuid, 'canonical');"
    )
    await db.status(f"UPDATE {schema}.inc_a SET address_key = '{_ADDR_1}'::uuid WHERE resource_id = 'r1';")
    await db.status(f"UPDATE {schema}.inc_b SET address_key = '{_ADDR_2}'::uuid WHERE resource_id = 'b1';")
    with pytest.raises(RuntimeError, match="alias integrity violation"):
        await rekey_native._materialize_partitioned_rekey_aliases(
            mod, schema, f"{schema}.{_OVERLAY_TABLE}", expected_generation=4, is_sequential=False
        )


async def test_single_hop_alias_rewrite_updates_staged_keys(patched_fhir):
    """Single-hop alias materialization rewrites active source keys across partitioned leaves."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    first_entries, second_entries = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), first_entries), ("inc_b", ("src_b",), second_entries)]
    )
    src_addr_key = await db.scalar(
        f"SELECT {schema}.addr_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;"
    )
    src_identity = await db.scalar(
        f"SELECT {schema}.addr_identity_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    tgt_addr_key = await db.scalar(
        f"SELECT {schema}.addr_key_v1('102 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;"
    )
    tgt_identity = await db.scalar(
        f"SELECT {schema}.addr_identity_key_v1('102 Main St', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    await db.status(f"UPDATE {schema}.inc_a SET address_key = '{src_addr_key}'::uuid;")
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, identity_key, premise_key, first_line, city_name, state_name, postal_code, country_code) "
        f"VALUES ('{tgt_addr_key}'::uuid, :tgt_id, '{_PREMISE_2}'::uuid, '102 Main St', 'Austin', 'TX', '78701', 'US');",
        tgt_id=tgt_identity,
    )
    await db.status(
        f"INSERT INTO {schema}.address_alias_v1 (source_address_key, target_address_key, source_identity_key, target_identity_key, alias_kind) "
        f"VALUES ('{src_addr_key}'::uuid, '{tgt_addr_key}'::uuid, :src_id, :tgt_id, 'canonical');",
        src_id=src_identity,
        tgt_id=tgt_identity,
    )
    alias_metrics = await rekey_native._materialize_partitioned_rekey_aliases(
        mod, schema, parent_ref, expected_generation=4, is_sequential=False
    )
    assert alias_metrics["alias_candidates"] == 2
    assert alias_metrics["aliases_materialized"] == 2
    assert alias_metrics["alias_residual_source_keys"] == 0
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {schema}.inc_a WHERE address_key = '{tgt_addr_key}'::uuid;")) == 2


async def test_frozen_stage_blocks_owner_dml_allows_deferred_indexes(patched_fhir):
    """Frozen stages block non-superuser owner DML while deferred ON ONLY index attach succeeds."""
    mod, _db, test_url, schema, _reader_role = patched_fhir
    owner_role = f"ovl_own_{uuid4().hex[:12]}"
    conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        await conn.execute(f'CREATE ROLE "{owner_role}" LOGIN;')
        await conn.execute(f'GRANT USAGE, CREATE ON SCHEMA "{schema}" TO "{owner_role}";')
        stage_name, leaf_name = "frz_idx_stage", "frz_idx_leaf"
        stage_ref, leaf_ref = mod._qt(schema, stage_name), mod._qt(schema, leaf_name)
        await conn.execute(part.create_partitioned_overlay_parent_sql(schema, stage_name, mod))
        await conn.execute(part.create_overlay_leaf_like_sql(mod, schema, leaf_name, stage_name))
        await conn.execute(f'ALTER TABLE {stage_ref} OWNER TO "{owner_role}";')
        await conn.execute(f'ALTER TABLE {leaf_ref} OWNER TO "{owner_role}";')
        await part._add_and_validate_leaf_check(mod, schema, leaf_name, ("src_a",))
        await conn.execute(f"ALTER TABLE {stage_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ('src_a');")
        spec = part.OverlayPartitionSpec(slot_label="s_a", bound_values=("src_a",), leaf_name=leaf_name)
        state = rekey_native._RekeyBuildState(
            schema,
            stage_name,
            stage_ref,
            "run_frz",
            rekey_native.configured_rekey_worker_settings(mod),
            final_specs=[spec],
        )
        await rekey_native._freeze_stage_and_clear_leaf_reads(mod, state)
        await conn.execute(f'SET ROLE "{owner_role}";')
        for target_ref in (stage_ref, leaf_ref):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await conn.execute(f"DELETE FROM {target_ref};")
        for statement in part.overlay_partition_index_statements(mod, schema, leaf_name, if_not_exists=False):
            await conn.execute(statement)
        for role, statement in part.overlay_partition_index_statements_by_role(
            mod, schema, stage_name, if_not_exists=False, only=True
        ).items():
            await conn.execute(statement)
            p_idx = mod._qt(schema, mod._address_overlay_index_name(stage_name, role))
            l_idx = mod._qt(schema, mod._address_overlay_index_name(leaf_name, role))
            await conn.execute(f"ALTER INDEX {p_idx} ATTACH PARTITION {l_idx};")
        await conn.execute(f"ANALYZE {leaf_ref};")
        await conn.execute(f"ANALYZE ONLY {stage_ref};")
        await conn.execute("RESET ROLE;")
        await rekey_native._assert_parent_index_attachment_topology(mod, schema, stage_name, [leaf_name])
    finally:
        await conn.execute("RESET ROLE;")
        await conn.close()
        drop_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
        try:
            await drop_conn.execute(f"DROP TABLE IF EXISTS {schema}.frz_idx_stage CASCADE;")
            await drop_conn.execute(f'REVOKE ALL ON SCHEMA "{schema}" FROM "{owner_role}";')
            await drop_conn.execute(f'DROP ROLE IF EXISTS "{owner_role}";')
        finally:
            await drop_conn.close()


async def test_sequential_small_pool_defers_archive_join_for_consistency(patched_fhir, monkeypatch):
    """Pool capacity four disables snapshots and defers archive joins so all leaves share hydrated coordinates."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    addr_key = await db.scalar(
        f"SELECT {schema}.addr_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;"
    )
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, premise_key, lat, long) "
        f"VALUES ('{addr_key}'::uuid, '{_PREMISE_1}'::uuid, 10.0, 20.0);"
    )
    parent_ref = await _create_partitioned_overlay(
        mod,
        db,
        schema,
        _OVERLAY_TABLE,
        [
            ("seq_a", ("src_a",), [_make_entry("src_a", "a1", 1, addr_key, overrides={"lat": None, "long": None})]),
            ("seq_b", ("src_b",), [_make_entry("src_b", "b1", 2, addr_key, overrides={"lat": None, "long": None})]),
        ],
    )
    call_counts = [0]
    orig_build_leaf = rekey_native._build_single_rekey_leaf

    async def _build_and_mutate_archive(*args, **kwargs):
        result = await orig_build_leaf(*args, **kwargs)
        call_counts[0] += 1
        if call_counts[0] == 1:
            await db.status(
                f"UPDATE {schema}.address_archive_v2 SET lat = 99.0, long = 88.0, premise_key = '{_PREMISE_2}'::uuid "
                f"WHERE address_key = '{addr_key}'::uuid;"
            )
        return result

    monkeypatch.setattr(overlay_verify, "_raw_pool_total_capacity", lambda _f: 4)
    monkeypatch.setattr(rekey_native, "_build_single_rekey_leaf", _build_and_mutate_archive)
    metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_seq_cons")
    assert metrics["published"] is True and call_counts[0] == 2
    coord_rows = await db.all(f"SELECT source_id, lat, long, premise_key::text FROM {parent_ref} ORDER BY source_id;")
    assert coord_rows == [
        ("src_a", Decimal("99.0"), Decimal("88.0"), _PREMISE_2),
        ("src_b", Decimal("99.0"), Decimal("88.0"), _PREMISE_2),
    ]


async def test_pre_archive_member_loss_gate_and_admitted_index_limits(patched_fhir, monkeypatch):
    """Member-loss gate runs regardless of batch mode and admitted builds keep zero parallel index workers."""
    from process import provider_directory_address_overlay_rekey_partitioned as rekey_part
    from process import provider_directory_address_overlay_role_parallel as role_parallel
    from process import provider_directory_cms_preparation as cms_prep

    mod, db, _test_url, schema, _reader_role = patched_fhir
    first_entries, _second_entries = _converging_entries()
    stage_ref = await _create_partitioned_overlay(
        mod, db, schema, "member_loss_stage", [("ml_leaf", ("src_a",), first_entries[:1])]
    )
    spec = part.OverlayPartitionSpec(slot_label="s_a", bound_values=("src_a",), leaf_name="ml_leaf")
    state = rekey_native._RekeyBuildState(
        schema, "member_loss_stage", stage_ref, "run_ml", rekey_native.configured_rekey_worker_settings(mod)
    )
    baseline = replace(await overlay_verify.capture_overlay_integrity_baseline(mod, stage_ref), expanded_member_count=5)
    with pytest.raises(RuntimeError, match="address_overlay_rekey_null_computed_address_keys_member_loss"):
        await rekey_native._assert_pre_archive_boundaries(
            mod, SimpleNamespace(schema=schema, build_fence=None, cancel_check=None), state, [spec], baseline
        )

    await db.status(part.create_overlay_leaf_like_sql(mod, schema, "adm_leaf", "member_loss_stage"))
    executed_statements: list[str] = []
    admitted_counts = [0]
    orig_status = db.status

    @asynccontextmanager
    async def _track_admitted(_fhir, **_kwargs):
        admitted_counts[0] += 1
        yield

    async def _track_status(statement, **params):
        executed_statements.append(statement)
        return await orig_status(statement, **params)

    monkeypatch.setattr(role_parallel, "_is_admitted_overlay_build", lambda _f: True)
    monkeypatch.setattr(cms_prep, "active_nonprofile_sql_transaction", _track_admitted)
    monkeypatch.setattr(db, "status", _track_status)
    await rekey_part._create_leaf_indexes_bounded(mod, state, "adm_leaf")
    assert admitted_counts[0] == 7
    assert not any("max_parallel_maintenance_workers" in stmt for stmt in executed_statements)
    monkeypatch.setattr(mod, "_hydrate_address_overlay_stage_from_archive", AsyncMock(return_value={}))
    await rekey_native._hydrate_stage_parent_once(mod, schema, stage_ref, is_sequential=True)
    assert admitted_counts[0] == 8


async def _seed_alias_pair(db: Database, schema: str) -> tuple[str, str]:
    src_key = await db.scalar(f"SELECT {schema}.addr_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;")
    src_id = await db.scalar(
        f"SELECT {schema}.addr_identity_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    tgt_key = await db.scalar(f"SELECT {schema}.addr_key_v1('102 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;")
    tgt_id = await db.scalar(
        f"SELECT {schema}.addr_identity_key_v1('102 Main St', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, identity_key, premise_key, first_line, city_name, "
        "state_name, postal_code, country_code, lat, long) "
        f"VALUES ('{tgt_key}'::uuid, :tgt_id, '{_PREMISE_1}'::uuid, '102 Main St', 'Austin', 'TX', '78701', 'US', 10.0, 20.0);",
        tgt_id=tgt_id,
    )
    await db.status(
        f"INSERT INTO {schema}.address_alias_v1 (source_address_key, target_address_key, source_identity_key, "
        "target_identity_key, alias_kind) "
        f"VALUES ('{src_key}'::uuid, '{tgt_key}'::uuid, :src_id, :tgt_id, 'canonical');",
        src_id=src_id,
        tgt_id=tgt_id,
    )
    return src_key, tgt_key


async def test_sequential_alias_and_direct_rows_share_hydrated_coordinates(patched_fhir, monkeypatch):
    """Deferring alias archive fields keeps aliased and direct rows consistent after archive updates."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    src_key, tgt_key = await _seed_alias_pair(db, schema)
    parent_ref = await _create_partitioned_overlay(
        mod,
        db,
        schema,
        _OVERLAY_TABLE,
        [
            ("al_a", ("src_a",), [_make_entry("src_a", "a1", 1, src_key, overrides={"lat": None, "long": None})]),
            (
                "al_b",
                ("src_b",),
                [
                    _make_entry(
                        "src_b", "b1", 2, tgt_key, overrides={"first_line": "102 Main St", "lat": None, "long": None}
                    )
                ],
            ),
        ],
    )
    orig_alias = rekey_native._materialize_partitioned_rekey_aliases

    async def _alias_and_mutate(*args, **kwargs):
        result = await orig_alias(*args, **kwargs)
        await db.status(
            f"UPDATE {schema}.address_archive_v2 SET lat = 99.0, long = 88.0, premise_key = '{_PREMISE_2}'::uuid "
            f"WHERE address_key = '{tgt_key}'::uuid;"
        )
        return result

    monkeypatch.setattr(overlay_verify, "_raw_pool_total_capacity", lambda _f: 4)
    monkeypatch.setattr(rekey_native, "_materialize_partitioned_rekey_aliases", _alias_and_mutate)
    metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_alias_cons")
    assert metrics["published"] is True and metrics["aliases_materialized"] == 1
    coord_rows = await db.all(
        f"SELECT source_id, address_key::text, lat, long, premise_key::text FROM {parent_ref} ORDER BY source_id;"
    )
    assert coord_rows == [
        ("src_a", tgt_key, Decimal("99.0"), Decimal("88.0"), _PREMISE_2),
        ("src_b", tgt_key, Decimal("99.0"), Decimal("88.0"), _PREMISE_2),
    ]


@pytest.mark.parametrize("pool_capacity,leaf_mode", [(5, "parallel"), (5, "single")])
async def test_parallel_and_single_leaf_alias_direct_rows_share_hydrated_coordinates(
    patched_fhir, monkeypatch, pool_capacity, leaf_mode
):
    """Parallel and single-leaf rekeys defer coordinate fills so aliased and direct rows match."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    src_key, tgt_key = await _seed_alias_pair(db, schema)
    first_row = _make_entry("src_a", "a1", 1, src_key, overrides={"lat": None, "long": None})
    second_row = _make_entry(
        "src_b" if leaf_mode == "parallel" else "src_a",
        "b1",
        2,
        tgt_key,
        overrides={"first_line": "102 Main St", "lat": None, "long": None},
    )
    leaf_specs = (
        [("p_a", ("src_a",), [first_row]), ("p_b", ("src_b",), [second_row])]
        if leaf_mode == "parallel"
        else [("s_a", ("src_a",), [first_row, second_row])]
    )
    parent_ref = await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, leaf_specs)
    orig_alias = rekey_native._materialize_partitioned_rekey_aliases

    async def _alias_then_mutate(*args, **kwargs):
        outcome = await orig_alias(*args, **kwargs)
        await db.status(
            f"UPDATE {schema}.address_archive_v2 SET lat = 77.0, long = 66.0, premise_key = '{_PREMISE_2}'::uuid "
            f"WHERE address_key = '{tgt_key}'::uuid;"
        )
        return outcome

    monkeypatch.setattr(overlay_verify, "_raw_pool_total_capacity", lambda _f: pool_capacity)
    monkeypatch.setattr(rekey_native, "_materialize_partitioned_rekey_aliases", _alias_then_mutate)
    metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id=f"run_prky_{leaf_mode}")
    assert metrics["published"] is True and metrics["aliases_materialized"] == 1
    coord_rows = await db.all(
        f"SELECT resource_id, address_key::text, lat, long, premise_key::text FROM {parent_ref} ORDER BY resource_id;"
    )
    assert coord_rows == [
        ("a1", tgt_key, Decimal("77.0"), Decimal("66.0"), _PREMISE_2),
        ("b1", tgt_key, Decimal("77.0"), Decimal("66.0"), _PREMISE_2),
    ]


async def test_admitted_parent_hydration_enforces_repeatable_read_snapshot(patched_fhir, monkeypatch):
    """Admitted parent hydration sets REPEATABLE READ before admission queries run."""
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
    from process import provider_directory_cms_preparation as cms_prep
    from tests.test_provider_directory_cms_preparation import _admission

    mod, db, test_url, schema, _reader_role = patched_fhir
    addr_key = await db.scalar(
        f"SELECT {schema}.addr_key_v1('100 Main St', NULL, 'Austin', 'TX', '78701', 'US')::text;"
    )
    await db.status(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, premise_key, lat, long) "
        f"VALUES ('{addr_key}'::uuid, '{_PREMISE_1}'::uuid, 10.0, 20.0);"
    )
    entry = _make_entry("src_a", "a1", 1, addr_key, overrides={"lat": None, "long": None})
    parent_ref = await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, [("ad_a", ("src_a",), [entry])])
    observed_settings: list[tuple[str, str]] = []
    reporter_tx_states: list[bool] = []
    orig_premise = overlay_stage_ops.backfill_stage_premise_keys
    mut_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))

    async def _premise_then_external_update(*args, **kwargs):
        iso_level = str(await db.scalar("SELECT current_setting('transaction_isolation');"))
        gather_val = str(await db.scalar("SELECT current_setting('max_parallel_workers_per_gather');"))
        observed_settings.append((iso_level, gather_val))
        outcome = await orig_premise(*args, **kwargs)
        await mut_conn.execute(
            f"UPDATE {schema}.address_archive_v2 SET lat = 99.0, long = 88.0, premise_key = '{_PREMISE_2}'::uuid "
            f"WHERE address_key = '{addr_key}'::uuid;"
        )
        return outcome

    async def _track_reporter(*, message: str) -> None:
        assert "hydrating" in message
        reporter_tx_states.append(overlay_alias_fast._has_outer_transaction(mod))

    admission = _admission()
    token = cms_prep._ACTIVE.set(admission)
    clock_value = admission.lease.max_build_deadline - timedelta(seconds=60)
    monkeypatch.setattr(mod, "_profile_capacity_preflight_clock", AsyncMock(return_value=clock_value))
    monkeypatch.setattr(overlay_stage_ops, "backfill_stage_premise_keys", _premise_then_external_update)
    try:
        with mod.overlay_keys.build_scope("run_adm_hyd", _track_reporter):
            await rekey_native._hydrate_stage_parent_once(mod, schema, parent_ref, is_sequential=True)
    finally:
        cms_prep._ACTIVE.reset(token)
        await mut_conn.close()
    assert reporter_tx_states == [False] and observed_settings == [("repeatable read", "0")]
    stored_row = await db.first(f"SELECT lat, long, premise_key::text FROM {parent_ref} WHERE resource_id = 'a1';")
    assert tuple(stored_row) == (Decimal("10.0"), Decimal("20.0"), _PREMISE_1)


async def test_partitioned_rekey_fast_post_swap_avoids_third_full_scan(patched_fhir, monkeypatch):
    """Frozen partitioned rekey runs exhaustive stage verification once and validates live swap via sample probe."""
    mod, db, _test_url, schema, reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    await db.status(f'GRANT SELECT ON TABLE {parent_ref} TO "{reader_role}";')
    exhaustive_calls = [0]
    orig_verify = overlay_verify.verify_overlay_stage_lossless

    async def _count_verify(*args, **kwargs):
        exhaustive_calls[0] += 1
        return await orig_verify(*args, **kwargs)

    monkeypatch.setattr(overlay_verify, "verify_overlay_stage_lossless", _count_verify)
    metrics = await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_2scan")
    assert metrics["published"] is True
    assert exhaustive_calls[0] == 1
    post_swap = metrics["post_swap_verification"]
    assert post_swap["pre_verified_frozen_stage"] is True
    assert post_swap["candidate_content_verified"] is True
    assert post_swap["live_sample_fingerprint_matched"] is True
    assert post_swap["sample_check"]["member_mismatches"] == 0
    assert post_swap["sample_check"]["timestamp_mismatches"] == 0
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{parent_ref}', 'SELECT');") is True


async def test_partitioned_rekey_post_swap_detects_missing_unsampled_partition(patched_fhir, monkeypatch):
    """Detaching an unsampled rekey leaf fails expected_live_bounds post-swap verification and rolls back."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entries_a, entries_b = _converging_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entries_a), ("inc_b", ("src_b",), entries_b)]
    )
    orig_verify = overlay_verify._verify_pre_frozen_post_swap

    async def _detach_second_leaf_before_verify(fhir_arg, schema_arg, target_rel, rollback_ref, baseline, **kwargs):
        leaves = await part.read_live_overlay_partition_catalog(fhir_arg, schema_arg, target_rel)
        assert len(leaves) >= 2
        await db.status(
            f"ALTER TABLE {mod._qt(schema_arg, target_rel)} DETACH PARTITION {mod._qt(schema_arg, leaves[-1].leaf_name)};"
        )
        return await orig_verify(fhir_arg, schema_arg, target_rel, rollback_ref, baseline, **kwargs)

    monkeypatch.setattr(overlay_verify, "_verify_pre_frozen_post_swap", _detach_second_leaf_before_verify)
    with pytest.raises(RuntimeError, match="address_overlay_post_swap_partition_catalog_mismatch"):
        await overlay_rekey.rekey_provider_directory_address_overlay(mod, schema, run_id="run_prky_missing_leaf")
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {parent_ref};")) == 3

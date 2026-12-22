# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for fast overlay verification and partition-native compaction."""

from __future__ import annotations

import asyncio
import importlib
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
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
from process import provider_directory_address_overlay_rekey_partitioned as rekey_part
from process import provider_directory_address_overlay_verify as overlay_verify
from process.control_cancel import ImportCancelledError

fhir = importlib.import_module("process.provider_directory_fhir")
pytestmark = pytest.mark.asyncio

_DSN_ENV = "HLTHPRT_OVERLAY_PARTITION_TEST_DSN"
_OVERLAY_TABLE = "provider_directory_address_overlay"
_ADDR_1 = "11111111-1111-1111-1111-111111111111"
_ADDR_2 = "22222222-2222-2222-2222-222222222222"
_ADDR_3 = "33333333-3333-3333-3333-333333333333"
_PREMISE_1 = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
_PREMISE_2 = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"


def _admin_url():
    raw = (
        os.getenv(_DSN_ENV)
        or os.getenv("NETWORK_REGISTRY_TEST_DSN")
        or os.getenv("HLTHPRT_DIRECTORY_ENTITIES_TEST_DSN")
    )
    if not raw:
        pytest.skip(f"set {_DSN_ENV} to run partitioned overlay compaction PostgreSQL tests")
    url = make_url(raw)
    if url.host not in {"localhost", "127.0.0.1"} or not url.drivername.startswith("postgresql"):
        pytest.fail("partitioned overlay compaction PostgreSQL tests require a local PostgreSQL URL")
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
        "(address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid, lat numeric, long numeric, "
        "first_line varchar, second_line varchar, city_name varchar, state_name varchar, "
        "postal_code varchar, country_code varchar)",
        f'CREATE TABLE "{schema}".address_alias_v1 '
        "(source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL, "
        "alias_kind text NOT NULL, revoked_at timestamptz)",
    )


@asynccontextmanager
async def _temp_db(schema: str = "mrf"):
    admin_url = _admin_url()
    db_name = f"hc_ovl_pcmp_{uuid4().hex[:16]}"
    assert re.fullmatch(r"hc_ovl_pcmp_[0-9a-f]{16}", db_name)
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
        database = fixture_values[0]
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", fixture_values[2])
        yield (fhir, *fixture_values)


def _make_row(
    source_id: str,
    resource_type: str,
    resource_id: str,
    npi: int,
    address_key: str,
    *,
    overrides: dict | None = None,
) -> dict:
    extra = overrides or {}
    loc = str(extra.get("loc", "loc_1"))
    default_rec = (
        f"provider_directory_fhir:{resource_type}:{source_id}:{resource_id}:{loc}"
        if resource_type == "PractitionerRole"
        else f"provider_directory_fhir:{resource_type}:{source_id}:{resource_id}"
    )
    return {
        "source_record_id": extra.get("source_record_id", default_rec),
        "source_id": source_id,
        "last_seen_run_id": extra.get("last_seen_run_id", "run_1"),
        "resource_type": resource_type,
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


async def _insert_rows(db: Database, table_ref: str, entry_list: list[dict]) -> None:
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
            await _insert_rows(db, leaf_ref, entry_list)
        await part._add_and_validate_leaf_check(mod, schema, leaf_name, bounds)
        for statement in part.overlay_partition_index_statements(mod, schema, leaf_name, if_not_exists=False):
            await db.status(statement)
        bound_sql = part.format_list_bound_values_sql(bounds)
        await db.status(f"ALTER TABLE {parent_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ({bound_sql});")
    return parent_ref


async def _assert_bidirectional_except_all_empty(db: Database, left_sql: str, right_sql: str) -> None:
    left_minus_right = await db.all(f"({left_sql}) EXCEPT ALL ({right_sql});")
    right_minus_left = await db.all(f"({right_sql}) EXCEPT ALL ({left_sql});")
    assert left_minus_right == [], f"left_minus_right={left_minus_right}"
    assert right_minus_left == [], f"right_minus_left={right_minus_left}"


def _build_entries_a() -> list[dict]:
    """Build source-A rows covering numeric scale, timestamps, NULLs, and colon-guarded IDs."""
    r3 = "provider_directory_fhir:PractitionerRole:src_a:role_3:loc_1"
    r4 = "provider_directory_fhir:PractitionerRole:src_a:role_4:loc_1"
    r5 = "provider_directory_fhir:PractitionerRole:src_a:role_5:loc_1"
    r6 = "provider_directory_fhir:PractitionerRole:src_a:role_6:loc_1"
    colon_1 = "provider_directory_fhir:PractitionerRole:src_a:100-NP:C-1:loc_9"
    colon_2 = "provider_directory_fhir:PractitionerRole:src_a:100-NP:C-2:loc_9"
    specs = (
        ("role_1", 1001, _ADDR_1, _ts_override(1, 2, lat="30.2")),
        ("role_2", 1001, _ADDR_1, _ts_override(5, 4, lat="30.20")),
        ("role_3", 1001, _ADDR_1, {**_ts_override(3, 9, lat="30.200"), "member_record_ids": [r3, r4]}),
        ("role_5", 1002, _ADDR_2, {**_ts_override(None, 1), "second_line": None, "member_record_ids": [r5, r6]}),
        ("100-NP:C-1", 1003, _ADDR_3, {"source_record_id": colon_1, "first_line": "300 Oak Ave"}),
        ("100-NP:C-2", 1003, _ADDR_3, {"source_record_id": colon_2, "first_line": "300 Oak Ave"}),
    )
    return [_make_row("src_a", "PractitionerRole", rid, npi, addr, overrides=ov) for rid, npi, addr, ov in specs]


def _ts_override(updated_day: int | None, published_day: int, *, lat: str | None = None) -> dict:
    updated_at = None if updated_day is None else datetime(2026, 12, updated_day)
    entry_by_col: dict = {"source_updated_at": updated_at, "published_at": datetime(2026, 12, published_day)}
    if lat is not None:
        entry_by_col["lat"] = Decimal(lat)
    return entry_by_col


def _build_entries_b() -> list[dict]:
    b1 = "provider_directory_fhir:PractitionerRole:src_b:b_1:loc_1"
    b2 = "provider_directory_fhir:PractitionerRole:src_b:b_2:loc_1"
    b3 = "provider_directory_fhir:PractitionerRole:src_b:b_3:loc_1"
    b4 = "provider_directory_fhir:PractitionerRole:src_b:b_4:loc_1"
    return [
        _make_row(
            "src_b",
            "PractitionerRole",
            "b_1",
            2001,
            _ADDR_1,
            overrides={
                "member_record_ids": [b1, b2],
                "source_updated_at": datetime(2026, 12, 2),
                "published_at": datetime(2026, 12, 2),
            },
        ),
        _make_row(
            "src_b",
            "PractitionerRole",
            "b_3",
            2001,
            _ADDR_1,
            overrides={
                "member_record_ids": [b3, b4],
                "source_updated_at": datetime(2026, 12, 8),
                "published_at": datetime(2026, 12, 3),
            },
        ),
        _make_row(
            "src_b",
            "Organization",
            "solo_b",
            2002,
            _ADDR_2,
            overrides={"premise_key": _PREMISE_2, "source_updated_at": datetime(2026, 12, 7)},
        ),
    ]


def _seed_mixed_collision_entries() -> tuple[list[dict], list[dict]]:
    """Build deterministic two-source fixtures covering numeric scale, timestamps, and colon IDs."""
    return _build_entries_a(), _build_entries_b()


async def _assert_except_all_parity_case(
    db: Database,
    colliding_ref: str,
    rel_ref: str,
    *,
    expected_colliding: int,
    source_filter_sql: str = "",
    include_tableoid: bool = False,
) -> None:
    count = fhir._coerce_rowcount(
        await db.status(
            rekey_part.compact_colliding_tids_create_sql(
                colliding_ref, rel_ref, source_filter_sql=source_filter_sql, include_tableoid=include_tableoid
            )
        )
    )
    assert count == expected_colliding
    fast_sql = rekey_part.compact_non_colliding_select_sql(
        rel_ref,
        source_filter_sql=source_filter_sql,
        colliding_ref=colliding_ref if expected_colliding > 0 else None,
        include_tableoid=include_tableoid,
    )
    legacy_sql = rekey_part.compact_fallback_select_sql(
        rel_ref, source_filter_sql=source_filter_sql, has_existing_members=True
    )
    await _assert_bidirectional_except_all_empty(db, fast_sql, legacy_sql)


async def test_zero_unnest_compact_matches_legacy_except_all(patched_fhir):
    """Bidirectional EXCEPT ALL parity holds for 0-collision, mixed-collision, and cross-leaf identical CTIDs."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("leaf_a", ("src_a",), entry_list_a), ("leaf_b", ("src_b",), entry_list_b)]
    )
    await _assert_except_all_parity_case(db, mod._qt(schema, "coll_a"), mod._qt(schema, "leaf_a"), expected_colliding=3)
    await _assert_except_all_parity_case(
        db,
        mod._qt(schema, "coll_all"),
        parent_ref,
        expected_colliding=5,
        source_filter_sql="AND src.source_id IN ('src_a', 'src_b')",
        include_tableoid=True,
    )
    zero_ref = mod._qt(schema, "leaf_zero")
    await db.status(part.create_overlay_leaf_like_sql(mod, schema, "leaf_zero", _OVERLAY_TABLE))
    await _insert_rows(
        db,
        zero_ref,
        [
            _make_row("src_a", "Organization", "z1", 3001, _ADDR_1),
            _make_row("src_a", "Organization", "z2", 3002, _ADDR_2),
        ],
    )
    await _assert_except_all_parity_case(db, mod._qt(schema, "coll_zero"), zero_ref, expected_colliding=0)


def _structural_edge_cases() -> list[tuple[str, list[str | None]]]:
    return [
        ("valid", ["p:t:s1:r1:l", "p:t:s1:r2:l"]),
        ("empty_arr", []),
        ("one_elem", ["p:t:s1:r1:l"]),
        ("dup_elem", ["p:t:s1:r1:l", "p:t:s1:r1:l"]),
        ("unsorted", ["p:t:s1:r2:l", "p:t:s1:r1:l"]),
        ("null_elem", ["p:t:s1:r1:l", None, "p:t:s1:r2:l"]),
        ("bad_rep", ["p:t:s1:r0:l", "p:t:s1:r1:l"]),
        ("bad_split", ["p:t:s1:r1:l", "p:t:s1::l"]),
    ]


async def test_structural_verifier_matches_legacy_on_edge_arrays(patched_fhir):
    """Fast parallel structural verifier agrees with exact legacy checks on every malformed array shape."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    table_ref = mod._qt(schema, "edge_ovl")
    await db.status(mod.provider_directory_address_overlay_table_sql(schema, "edge_ovl"))
    for label, members in _structural_edge_cases():
        await db.status(f"TRUNCATE TABLE {table_ref};")
        entry = _make_row(
            "s1",
            "PractitionerRole",
            "r1",
            1,
            _ADDR_1,
            overrides={"source_record_id": "p:t:s1:r1:l", "member_record_ids": members},
        )
        await _insert_rows(db, table_ref, [entry])
        fast_checks = await overlay_verify.check_overlay_stage_structure(mod, table_ref)
        legacy_checks = await overlay_verify._run_exact_structural_checks(mod, table_ref)
        assert fast_checks == legacy_checks, f"case={label} fast={fast_checks} legacy={legacy_checks}"
        assert bool(fast_checks.violations()) == (label != "valid")
    for label, array_sql in (
        ("zero_based", "'[0:1]={p:t:s1:r1:l,p:t:s1:r2:l}'::varchar[]"),
        ("two_dim", "ARRAY[['p:t:s1:r1:l','p:t:s1:r2:l'],['p:t:s1:r3:l','p:t:s1:r4:l']]::varchar[]"),
    ):
        await db.status(f"TRUNCATE TABLE {table_ref};")
        await db.status(
            f"INSERT INTO {table_ref} (source_record_id, source_id, resource_type, resource_id, npi, address_key, member_record_ids) "
            f"VALUES ('p:t:s1:r1:l', 's1', 'PractitionerRole', 'r1', 1, '{_ADDR_1}'::uuid, {array_sql});"
        )
        assert await overlay_verify.check_overlay_stage_structure(mod, table_ref) == (
            await overlay_verify._run_exact_structural_checks(mod, table_ref)
        )


async def test_seeded_digest_singleton_to_collapsed_and_tampering(patched_fhir):
    """Seeded digests match singleton->collapsed across parallel leaves and detect tampering or 32-bit fold."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    r1, r2, r3 = "p:t:src_a:r1:l1", "p:t:src_a:r2:l1", "p:t:src_b:r3:l1"
    sing_ref = mod._qt(schema, "sing_ovl")
    await db.status(mod.provider_directory_address_overlay_table_sql(schema, "sing_ovl"))
    await _insert_rows(
        db,
        sing_ref,
        [
            _make_row("src_a", "PractitionerRole", "r1", 10, _ADDR_1, overrides={"source_record_id": r1}),
            _make_row("src_a", "PractitionerRole", "r2", 10, _ADDR_1, overrides={"source_record_id": r2}),
            _make_row("src_b", "PractitionerRole", "r3", 20, _ADDR_2, overrides={"source_record_id": r3}),
        ],
    )
    sing_base = await overlay_verify.capture_overlay_integrity_baseline(mod, sing_ref, assume_singleton_first=True)
    assert sing_base.has_existing_members is False and sing_base.digest_mode == overlay_verify.DIGEST_MODE_SEEDED
    leaf_a_entry = _make_row(
        "src_a",
        "PractitionerRole",
        "r1",
        10,
        _ADDR_1,
        overrides={"source_record_id": r1, "member_record_ids": [r1, r2]},
    )
    leaf_b_entry = _make_row("src_b", "PractitionerRole", "r3", 20, _ADDR_2, overrides={"source_record_id": r3})
    part_ref = await _create_partitioned_overlay(
        mod,
        db,
        schema,
        "coll_ovl",
        [("c_leaf_a", ("src_a",), [leaf_a_entry]), ("c_leaf_b", ("src_b",), [leaf_b_entry])],
    )
    _cand, report = await overlay_verify.verify_overlay_stage_lossless(mod, part_ref, sing_base, strict_content=True)
    assert report["verified"] is True
    await db.status(f"UPDATE {schema}.c_leaf_a SET first_line = '999 Tampered St' WHERE source_record_id = '{r1}';")
    with pytest.raises(RuntimeError, match="full_content_digest_mismatch"):
        await overlay_verify.verify_overlay_stage_lossless(mod, part_ref, sing_base, strict_content=True)
    await db.status(f"UPDATE {schema}.c_leaf_a SET last_seen_run_id = 'run_tampered' WHERE source_record_id = '{r1}';")
    with pytest.raises(RuntimeError, match="identity_mapping_digest_mismatch"):
        await overlay_verify.verify_overlay_stage_lossless(mod, part_ref, sing_base, strict_content=False)
    assert await db.scalar(
        "SELECT hashtextextended('p:t:s:r1:l', 0) <> hashtextextended('p:t:s:r1:l', (1::bigint << 32) | 1);"
    )


async def test_malformed_incumbent_falls_back_to_legacy_digest(patched_fhir):
    """Bad split in a non-representative member forces automatic exact_legacy fallback."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    r1 = "p:t:src_a:r1:l1"
    bad_ref = mod._qt(schema, "bad_split_ovl")
    await db.status(mod.provider_directory_address_overlay_table_sql(schema, "bad_split_ovl"))
    bad_entry = _make_row(
        "src_a",
        "PractitionerRole",
        "r1",
        10,
        _ADDR_1,
        overrides={"source_record_id": r1, "member_record_ids": [r1, "p:t:src_a::l1"]},
    )
    await _insert_rows(db, bad_ref, [bad_entry])
    bad_base = await overlay_verify.capture_overlay_integrity_baseline(mod, bad_ref, assume_singleton_first=True)
    assert bad_base.digest_mode == overlay_verify.DIGEST_MODE_LEGACY
    assert bad_base.is_structurally_valid is False


async def test_direct_logged_ctas_zero_scan_attach_proof(patched_fhir):
    """Direct LOGGED CTAS with combined NOT NULL + CHECK attaches scan-free without changing index filenodes."""
    mod, db, test_url, schema, _reader_role = patched_fhir
    entry_list_a, _entry_list_b = _seed_mixed_collision_entries()
    inc_ref = await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a)])
    stage_parent = "ctas_attach_parent"
    stage_parent_ref = mod._qt(schema, stage_parent)
    await _create_partitioned_overlay(mod, db, schema, stage_parent, [])
    temp_leaf = "ctas_attach_leaf"
    temp_leaf_ref = mod._qt(schema, temp_leaf)
    select_sql = rekey_part.compact_non_colliding_select_sql(
        inc_ref, source_filter_sql="AND src.source_id IN ('src_a')"
    )
    await db.status(f"CREATE TABLE {temp_leaf_ref} WITH (autovacuum_enabled = false) AS {select_sql};")
    await db.status(rekey_part._combined_leaf_constraints_sql(mod, schema, temp_leaf, ("src_a",)))
    for statement in part.overlay_partition_index_statements(mod, schema, temp_leaf, if_not_exists=False):
        await db.status(statement)
    raw_conn = await asyncpg.connect(test_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        idx_sql = "SELECT c.relname, c.relfilenode FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid = to_regclass($1) ORDER BY c.relname"
        before_by_name = {
            entry["relname"]: entry["relfilenode"] for entry in await raw_conn.fetch(idx_sql, temp_leaf_ref)
        }
        notices: list[str] = []
        raw_conn.add_log_listener(lambda _conn, msg: notices.append(str(msg.message)))
        await raw_conn.execute("SET client_min_messages = DEBUG1")
        await raw_conn.execute(
            f"ALTER TABLE {stage_parent_ref} ATTACH PARTITION {temp_leaf_ref} FOR VALUES IN ('src_a');"
        )
        after_by_name = {
            entry["relname"]: entry["relfilenode"] for entry in await raw_conn.fetch(idx_sql, temp_leaf_ref)
        }
        assert before_by_name == after_by_name and len(after_by_name) == 7
        assert any("implied by existing constraints" in notice for notice in notices), notices
    finally:
        await raw_conn.close()


async def test_partitioned_compact_grants_autovacuum_and_empty_root(patched_fhir):
    """End-to-end partitioned compact preserves indexes, parent-only grants, autovacuum reset, and empty root."""
    mod, db, _test_url, schema, reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    await db.status(f'GRANT SELECT ON TABLE {parent_ref} TO "{reader_role}";')
    metrics = await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_pcmp_1")
    assert metrics["published"] is True and metrics["partition_count"] == 2
    assert metrics["rows"] == 6 and metrics["expanded_member_rows"] == 13
    assert metrics["stage_verification"]["colliding_rows_recollapsed"] == 5
    assert await part.has_exact_partitioned_overlay_indexes(mod, parent_ref) is True
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{parent_ref}', 'SELECT');") is True
    for leaf in await part.read_live_overlay_partition_catalog(mod, schema, _OVERLAY_TABLE):
        leaf_ref = mod._qt(schema, leaf.leaf_name)
        assert leaf.relpersistence == "p"
        assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{leaf_ref}', 'SELECT');") is False
        relopts = await db.scalar("SELECT reloptions FROM pg_class WHERE oid = to_regclass(:rel);", rel=leaf_ref)
        assert not relopts or "autovacuum_enabled=false" not in relopts
    assert (
        await db.all(
            f"SELECT tablename FROM pg_tables WHERE schemaname = '{schema}' AND (tablename LIKE 'pd_addr_overlay_%' OR tablename LIKE 'provider_directory_address_overlay_stage_%')"
        )
        == []
    )
    await db.status(f"DROP TABLE {parent_ref} CASCADE;")
    await _create_partitioned_overlay(mod, db, schema, _OVERLAY_TABLE, [])
    empty_metrics = await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_pcmp_empty")
    assert empty_metrics["published"] is True and empty_metrics["rows"] == 0 and empty_metrics["partition_count"] == 0


async def test_partitioned_compact_rollback_and_revision_refusal(patched_fhir, monkeypatch):
    """Partitioned-to-partitioned rollback restores full tree on failure and refuses when revision advances."""
    mod, db, _test_url, schema, reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    await db.status(f'GRANT SELECT ON TABLE {parent_ref} TO "{reader_role}";')
    orig_oid = await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref)
    receipt_table = mod.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE

    async def _fail_clean(*_args, **_kwargs):
        raise RuntimeError("simulated_part_post_swap_fail")

    monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _fail_clean)
    with pytest.raises(RuntimeError, match="simulated_part_post_swap_fail"):
        await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_prb_ok")
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {parent_ref};")) == 9
    assert await part.has_exact_partitioned_overlay_indexes(mod, parent_ref) is True
    assert await db.scalar(f"SELECT has_table_privilege('{reader_role}', '{parent_ref}', 'SELECT');") is True
    assert (
        int(
            await db.scalar(
                f"SELECT generation FROM {schema}.{receipt_table} WHERE artifact_name = '{_OVERLAY_TABLE}';"
            )
        )
        == 4
    )

    async def _bump_and_fail(*_args, **_kwargs):
        await db.status(
            f"UPDATE {schema}.{receipt_table} SET generation = 99 WHERE artifact_name = '{_OVERLAY_TABLE}';"
        )
        raise RuntimeError("simulated_part_post_swap_fail")

    monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _bump_and_fail)
    with pytest.raises(RuntimeError, match="address_overlay_rollback_refused_revision_changed"):
        await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_prb_refuse")
    assert int(await db.scalar(f"SELECT COUNT(*) FROM {parent_ref};")) == 6
    assert (
        int(
            await db.scalar(
                f"SELECT generation FROM {schema}.{receipt_table} WHERE artifact_name = '{_OVERLAY_TABLE}';"
            )
        )
        == 99
    )


async def test_partitioned_compact_cancellation_cleans_unattached_leaves(patched_fhir):
    """Cancellation mid-build drains worker tasks and leaves zero leaked stage or unattached leaf tables."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    cancel_counts = [0]

    async def _cancel_after_first() -> None:
        cancel_counts[0] += 1
        if cancel_counts[0] >= 2:
            raise asyncio.CancelledError("simulated_cancel")

    with pytest.raises(asyncio.CancelledError):
        await overlay_rekey.compact_provider_directory_address_overlay(
            mod, schema, run_id="run_pcmp_cancel", cancel_check=_cancel_after_first
        )
    leftover = await db.all(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{schema}' "
        "AND (tablename LIKE 'pd_addr_overlay_%' OR tablename LIKE 'provider_directory_address_overlay_stage_%')"
    )
    assert leftover == []


async def _assert_no_leaked_overlay_stages(db: Database, schema: str) -> None:
    leftover = await db.all(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{schema}' "
        "AND (tablename LIKE 'pd_addr_overlay_%' OR tablename LIKE 'provider_directory_address_overlay_stage_%')"
    )
    assert leftover == []


async def test_worker_limits_clamp_to_default_pool_capacity(patched_fhir, monkeypatch):
    """Verify and compact worker concurrency reserve lock and heartbeat connections on pool_max=5."""
    mod, _db, _test_url, _schema, _reader_role = patched_fhir
    monkeypatch.setenv("HLTHPRT_OVERLAY_VERIFY_MAX_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_OVERLAY_COMPACT_MAX_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_OVERLAY_COMPACT_INDEX_CONCURRENCY", "4")
    max_verify, _gather = overlay_verify._verify_worker_limits(mod)
    assert max_verify == 3
    compact_cfg = rekey_part.configured_compact_worker_settings(mod)
    assert compact_cfg.max_workers == 3
    assert compact_cfg.index_concurrency == 1
    assert (compact_cfg.max_workers - 1) + compact_cfg.index_concurrency <= 3


async def test_parallel_verify_rejects_cancelled_leaf_worker(patched_fhir, monkeypatch):
    """Independently cancelled child task in parallel verification fails instead of returning verified=True."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    baseline = await overlay_verify.capture_overlay_integrity_baseline(mod, parent_ref)
    original_run_first = overlay_verify._run_parallel_first
    call_counts = [0]

    async def _cancel_second_leaf(target_mod, query_sql, *, gather_workers=None, **params):
        call_counts[0] += 1
        if call_counts[0] == 2:
            current_task = asyncio.current_task()
            assert current_task is not None
            current_task.cancel()
            await asyncio.sleep(0)
        return await original_run_first(target_mod, query_sql, gather_workers=gather_workers, **params)

    monkeypatch.setattr(overlay_verify, "_run_parallel_first", _cancel_second_leaf)
    with pytest.raises(asyncio.CancelledError):
        await overlay_verify.verify_overlay_stage_lossless(mod, parent_ref, baseline, strict_content=True)
    with pytest.raises(RuntimeError, match="overlay_verify_incomplete_leaf_results"):
        overlay_verify._require_complete_leaf_outputs([None], parent_ref)


async def test_import_cancelled_error_unwraps_and_prevents_cutover(patched_fhir, monkeypatch):
    """Cooperative cancellation unwraps from leaf TaskGroup and blocks cutover after verification."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    orig_oid = await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref)

    async def _cancel_leaf_immediately() -> None:
        raise ImportCancelledError("leaf_cooperative_cancel")

    with pytest.raises(ImportCancelledError, match="leaf_cooperative_cancel"):
        await overlay_rekey.compact_provider_directory_address_overlay(
            mod, schema, run_id="run_pcmp_imp_cancel", cancel_check=_cancel_leaf_immediately
        )
    await _assert_no_leaked_overlay_stages(db, schema)

    verify_flags = [False]
    orig_verify = overlay_verify.verify_overlay_stage_lossless

    async def _mark_verified(*args, **kwargs):
        result = await orig_verify(*args, **kwargs)
        verify_flags[0] = True
        return result

    async def _cancel_after_verify() -> None:
        if verify_flags[0]:
            raise ImportCancelledError("pre_cutover_cancel")

    monkeypatch.setattr(overlay_verify, "verify_overlay_stage_lossless", _mark_verified)
    with pytest.raises(ImportCancelledError, match="pre_cutover_cancel"):
        await overlay_rekey.compact_provider_directory_address_overlay(
            mod, schema, run_id="run_pcmp_pre_cut", cancel_check=_cancel_after_verify
        )
    assert verify_flags[0] is True
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    await _assert_no_leaked_overlay_stages(db, schema)


async def test_cancel_during_swap_preparation_cleans_candidate_tree(patched_fhir, monkeypatch):
    """Cancellation inside capture_incumbent_alias_generation drops the full staged partitioned tree."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    orig_oid = await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref)

    async def _cancel_receipt(*_args, **_kwargs):
        raise asyncio.CancelledError("cancel_during_swap_prep")

    monkeypatch.setattr(overlay_verify, "capture_incumbent_alias_generation", _cancel_receipt)
    with pytest.raises(asyncio.CancelledError):
        await overlay_rekey.compact_provider_directory_address_overlay(mod, schema, run_id="run_pcmp_prep_cancel")
    assert await db.scalar("SELECT to_regclass(:rel)::oid::text;", rel=parent_ref) == orig_oid
    await _assert_no_leaked_overlay_stages(db, schema)


async def test_non_canonical_source_record_id_uniqueness_gate(patched_fhir):
    """Canonical overlays record zero non-canonical rows; duplicates across leaves fail when present."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    entry_list_a, entry_list_b = _seed_mixed_collision_entries()
    parent_ref = await _create_partitioned_overlay(
        mod, db, schema, _OVERLAY_TABLE, [("inc_a", ("src_a",), entry_list_a), ("inc_b", ("src_b",), entry_list_b)]
    )
    canonical_baseline = await overlay_verify.capture_overlay_integrity_baseline(mod, parent_ref)
    assert canonical_baseline.non_canonical_source_id_rows == 0
    await rekey_part._assert_global_source_record_uniqueness(mod, parent_ref, 0)

    await db.status(f"UPDATE {schema}.inc_a SET source_record_id = 'legacy_shared_id' WHERE resource_id = 'role_1';")
    await db.status(f"UPDATE {schema}.inc_b SET source_record_id = 'legacy_shared_id' WHERE resource_id = 'solo_b';")
    dup_baseline = await overlay_verify.capture_overlay_integrity_baseline(mod, parent_ref)
    assert dup_baseline.non_canonical_source_id_rows == 2
    with pytest.raises(RuntimeError, match="address_overlay_compact_duplicate_source_record_id:legacy_shared_id"):
        await rekey_part._assert_global_source_record_uniqueness(
            mod, parent_ref, dup_baseline.non_canonical_source_id_rows
        )


def _walk_plan_nodes(node: dict) -> list[dict]:
    nodes = [node]
    for child in node.get("Plans") or ():
        nodes.extend(_walk_plan_nodes(child))
    return nodes


def _assert_scalarized_verify_plan(label: str, plan_root: dict) -> None:
    plan_nodes = _walk_plan_nodes(plan_root)
    agg_nodes = [node for node in plan_nodes if node.get("Node Type") == "Aggregate"]
    assert agg_nodes, f"{label} missing Aggregate node: {plan_nodes}"
    for agg in agg_nodes:
        output_exprs = agg.get("Output") or ()
        assert output_exprs, f"{label} empty Aggregate Output: {agg}"
        assert "member_record_ids" not in " ".join(str(expr) for expr in output_exprs), agg
        assert "member_record_ids" not in str(agg.get("Filter") or ""), agg

    func_scans = [node for node in plan_nodes if node.get("Node Type") == "Function Scan"]
    assert len(func_scans) == 2, f"{label} expected 2 unflattened Function Scan nodes: {func_scans}"
    meta_scan = next((fn for fn in func_scans if fn.get("Alias") in {"rc", "am"}), None)
    expand_scan = next((fn for fn in func_scans if fn.get("Alias") == "u"), None)
    assert meta_scan is not None and expand_scan is not None, func_scans
    assert "member_record_ids" not in str(meta_scan.get("Filter") or ""), meta_scan
    assert "member_record_ids" not in str(expand_scan.get("Filter") or ""), expand_scan
    assert any("shape_ok" in str(call) for call in (expand_scan.get("Function Call") or ())) or "shape_ok" in str(
        expand_scan.get("Function Call") or ""
    ), expand_scan

    outer_joins = [
        node
        for node in plan_nodes
        if node.get("Node Type") == "Nested Loop"
        and any(child.get("Alias") == "u" for child in (node.get("Plans") or ()))
    ]
    assert outer_joins, f"{label} missing Nested Loop over member expansion u: {plan_nodes}"
    for join_node in outer_joins:
        assert "member_record_ids" not in " ".join(str(expr) for expr in (join_node.get("Output") or ())), join_node
        assert "member_record_ids" not in str(join_node.get("Filter") or ""), join_node


def _assert_hashed_rollback_sample_plan(plan_root: dict) -> None:
    rb_matched_roots = [node for node in _walk_plan_nodes(plan_root) if node.get("Subplan Name") == "CTE rb_matched"]
    assert len(rb_matched_roots) == 1, plan_root
    rb_nodes = _walk_plan_nodes(rb_matched_roots[0])
    assert not any(
        "rb_member.member_record_id" in str(node.get("Filter") or "") and "= ANY (" in str(node.get("Filter") or "")
        for node in rb_nodes
    ), rb_nodes
    has_hashed_join = any(
        node.get("Node Type") == "Hash Join"
        and "rb_member.member_record_id" in str(node.get("Hash Cond") or "")
        and "live_expanded" in str(node.get("Hash Cond") or "")
        and "member_record_id" in str(node.get("Hash Cond") or "")
        for node in rb_nodes
    )
    scans_live_members = any(
        node.get("CTE Name") == "live_expanded"
        and any("member_record_id" in str(col) for col in (node.get("Output") or ()))
        for node in rb_nodes
    )
    has_hashed_subplan = scans_live_members and any(
        "hashed SubPlan" in str(node.get("Filter") or "")
        and "rb_member.member_record_id" in str(node.get("Filter") or "")
        for node in rb_nodes
    )
    assert has_hashed_join or has_hashed_subplan, rb_nodes


async def test_expanded_verify_plans_avoid_post_unnest_member_array_access(patched_fhir):
    """Combined verify, fast structural, and rollback sample plans avoid quadratic array work."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    table_ref = mod._qt(schema, "plan_verify_ovl")
    await db.status(mod.provider_directory_address_overlay_table_sql(schema, "plan_verify_ovl"))
    members = [f"provider_directory_fhir:practitioner_role:src_a:role_{idx:05d}:loc_1" for idx in range(1, 2001)]
    await _insert_rows(
        db,
        table_ref,
        [
            _make_row(
                "src_a",
                "PractitionerRole",
                "role_00001",
                1001,
                _ADDR_1,
                overrides={"source_record_id": members[0], "member_record_ids": members},
            ),
            _make_row("src_a", "Organization", "org_solo", 1002, _ADDR_2),
        ],
    )
    await db.status(f"ANALYZE {table_ref};")

    for label, sql in (
        ("combined_verify", overlay_verify._combined_expanded_verify_sql(table_ref)),
        ("fast_structural", overlay_verify._fast_structural_checks_sql(table_ref)),
    ):
        plan_json = await db.scalar(f"EXPLAIN (VERBOSE, FORMAT JSON, COSTS OFF) {sql}")
        _assert_scalarized_verify_plan(label, plan_json[0]["Plan"])

    baseline = await overlay_verify.capture_overlay_integrity_baseline(mod, table_ref, assume_singleton_first=False)
    assert (baseline.row_count, baseline.collapsed_groups, baseline.expanded_member_count) == (2, 1, 2001)
    assert baseline.is_structurally_valid is True
    assert baseline.digest_mode == overlay_verify.DIGEST_MODE_SEEDED
    checks = await overlay_verify.check_overlay_stage_structure(mod, table_ref)
    assert checks == overlay_verify.OverlayStageStructuralChecks(0, 0, 0, 0, 0)
    assert checks == await overlay_verify._run_exact_structural_checks(mod, table_ref)

    sample_sql = overlay_verify._collapsed_sample_query_sql(table_ref, table_ref, rollback_has_existing_members=True)
    sample_plan = await db.scalar(f"EXPLAIN (VERBOSE, FORMAT JSON, COSTS OFF) {sample_sql}", sample_limit=200)
    _assert_hashed_rollback_sample_plan(sample_plan[0]["Plan"])
    sample_report = await overlay_verify.verify_collapsed_sample_against_rollback(
        mod, table_ref, table_ref, rollback_has_existing_members=True, sample_limit=200
    )
    assert sample_report["sampled_collapsed_groups"] == 1
    assert sample_report["sampled_expanded_members"] == 2000
    assert sample_report["member_mismatches"] == 0
    assert sample_report["timestamp_mismatches"] == 0


_RAW_COUNTER_EDGE_CASES = (
    (
        "valid",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY['p:t:s1:r1:l','p:t:s1:r2:l']::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 0, 0, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_SEEDED,
    ),
    (
        "empty_arr",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY[]::varchar[]",
        overlay_verify._CombinedVerifyCounters(1, 1, 1, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "array_null",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY[NULL]::varchar[]",
        overlay_verify._CombinedVerifyCounters(1, 0, 1, 0, 1, 0, 1),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "null_first",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY[NULL,'p:t:s1:r1:l']::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 0, 1, 0, 1, 1, 1),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "null_last",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY['p:t:s1:r1:l',NULL]::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 0, 0, 0, 1, 1, 1),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "rep_split_only",
        "p:t:s1:r1:l",
        "other_res",
        "ARRAY['p:t:s1:r1:l','p:t:s1:r2:l']::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 0, 0, 1, 0, 0, 0),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "bad_rep_only",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY['p:t:s1:r0:l','p:t:s1:r1:l']::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 0, 1, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_SEEDED,
    ),
    (
        "two_to_three",
        "p:t:s1:r1:l",
        "r1",
        "'[2:3]={p:t:s1:r1:l,p:t:s1:r2:l}'::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 1, 1, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "zero_based_rep_matches_subscript_one",
        "p:t:s1:r1:l",
        "r1",
        "'[0:1]={p:t:s1:r0:l,p:t:s1:r1:l}'::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 1, 0, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
    (
        "two_dim",
        "p:t:s1:r1:l",
        "r1",
        "ARRAY[['p:t:s1:r1:l','p:t:s1:r2:l'],['p:t:s1:r3:l','p:t:s1:r4:l']]::varchar[]",
        overlay_verify._CombinedVerifyCounters(0, 1, 1, 0, 0, 0, 0),
        overlay_verify.DIGEST_MODE_LEGACY,
    ),
)


async def test_expanded_verify_raw_counters_and_digest_mode_on_edge_arrays(patched_fhir):
    """Both scalarized SQL builders report exact raw counters and digest-mode selection on edge array shapes."""
    mod, db, _test_url, schema, _reader_role = patched_fhir
    table_ref = mod._qt(schema, "raw_counter_ovl")
    await db.status(mod.provider_directory_address_overlay_table_sql(schema, "raw_counter_ovl"))

    for label, src_rec_id, res_id, array_sql, expected_counters, expected_mode in _RAW_COUNTER_EDGE_CASES:
        await db.status(f"TRUNCATE TABLE {table_ref};")
        await db.status(
            f"INSERT INTO {table_ref} (source_record_id, source_id, resource_type, resource_id, npi, address_key, member_record_ids) "
            f"VALUES (:src_rec_id, 's1', 'PractitionerRole', :res_id, 1, '{_ADDR_1}'::uuid, {array_sql});",
            src_rec_id=src_rec_id,
            res_id=res_id,
        )
        fast_rec = await db.first(overlay_verify._fast_structural_checks_sql(table_ref))
        fast_counters = overlay_verify._parse_combined_counters(fast_rec, 0)
        combined_rec = await db.first(overlay_verify._combined_expanded_verify_sql(table_ref))
        combined_counters = overlay_verify._parse_combined_counters(combined_rec, 5)
        assert fast_counters == expected_counters, f"{label} fast={fast_counters} expected={expected_counters}"
        assert combined_counters == expected_counters, (
            f"{label} combined={combined_counters} expected={expected_counters}"
        )
        baseline = await overlay_verify.capture_overlay_integrity_baseline(mod, table_ref, assume_singleton_first=False)
        assert baseline.digest_mode == expected_mode, f"{label} mode={baseline.digest_mode} expected={expected_mode}"
        assert baseline.is_structurally_valid is (label == "valid"), label

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity and concurrency tests for Stage 3-6 network generation optimizations."""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import struct
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_stats as stats_mod
from process import network_typed_slice_native as typed_slice_native
from process import registry_imported_catalog_preparation as catalog_prep
from process import registry_membership_composition_stage as comp_stage
from process import registry_native_provider_source as providers
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
)
from process.network_membership_copy import MembershipCopyTarget
from process.network_stats_contract import (
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    SUMMARY_TABLE,
)
from process.registry_fhir_catalog_custody import FHIRCatalogTarget
from process.registry_fhir_catalog_store import create_fhir_catalog_candidate
from process.registry_native_network_catalog import native_catalog_descriptor
from tests.test_registry_imported_source_inventory import native_aca_source, native_ptg_source


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("REGISTRY_CATALOG_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN or REGISTRY_CATALOG_TEST_DSN must select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _encode_three_col_copy(tuples):
    buf = bytearray(b"PGCOPY\n\xff\r\n\x00" + struct.pack("!II", 0, 0))
    for slot, key_text, npi in tuples:
        key_bytes = key_text.encode("utf-8")
        buf.extend(struct.pack("!hii", 3, 4, slot))
        buf.extend(struct.pack("!i", len(key_bytes)))
        buf.extend(key_bytes)
        buf.extend(struct.pack("!iq", 8, npi))
    buf.extend(struct.pack("!h", -1))
    return bytes(buf)


def _decode_five_col_copy(copy_bytes):
    assert copy_bytes[:11] == b"PGCOPY\n\xff\r\n\x00"
    pos, decoded = 19, []
    while True:
        (ncols,) = struct.unpack_from("!h", copy_bytes, pos)
        pos += 2
        if ncols == -1:
            break
        assert ncols == 5
        cols = []
        for _ in range(5):
            (flen,) = struct.unpack_from("!i", copy_bytes, pos)
            pos += 4
            cols.append(copy_bytes[pos : pos + flen])
            pos += flen
        decoded.append(
            (
                struct.unpack("!i", cols[0])[0],
                cols[1].decode("utf-8"),
                cols[2].decode("utf-8"),
                cols[3].decode("utf-8"),
                struct.unpack("!i", cols[4])[0],
            )
        )
    return decoded


@pytest.mark.asyncio
async def test_aca_demuxer_concurrent_slot_readers_and_digest_parity():
    """Verify Rust AcaBinaryDemuxer matches Python spools and supports concurrent slot reads."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    demux_cls = getattr(ptg2_address_canon, "AcaBinaryDemuxer", None)
    if demux_cls is None:
        pytest.skip("AcaBinaryDemuxer not compiled in installed wheel")
    stream = _encode_three_col_copy([(slot % 4, f"ACA/{slot}/key", 1234567893 + slot) for slot in range(40)])
    rust_demux = providers._ACABinaryDemuxer(4)
    for offset in range(0, len(stream), 19):
        await rust_demux.consume(stream[offset : offset + 19])
    rust_summaries = rust_demux.finish()
    try:

        async def _read_slot(slot_idx):
            """Rewind and drain one slot reader concurrently with other slots."""
            reader = rust_demux.spools[slot_idx].spool
            reader.seek(0)
            parts = []
            while chunk := reader.read(29):
                parts.append(chunk)
                await asyncio.sleep(0)
            return b"".join(parts)

        slot_blobs = await asyncio.gather(*(_read_slot(idx) for idx in range(4)))
        for idx, (row_count, digest_hex) in enumerate(rust_summaries):
            assert row_count == 10
            expected = hashlib.sha256((providers.CONTRACT + ":binary:").encode() + slot_blobs[idx]).hexdigest()
            assert digest_hex == expected
    finally:
        rust_demux.close_all()


@pytest.mark.asyncio
async def test_native_provider_fact_mapper_postgres_jsonb_parity():
    """Verify NativeProviderFactMapper evidence_id hashes match PostgreSQL jsonb_build_array::text."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    mapper_cls = getattr(ptg2_address_canon, "NativeProviderFactMapper", None)
    if mapper_cls is None:
        pytest.skip("NativeProviderFactMapper not compiled in installed wheel")
    dsn = _test_dsn()
    gen_id = "ab" * 32
    tricky_keys = ('PTG"quoted\\slash', "ACA\tline\nctrl\x01", "UTF8-caf\u00e9")
    valid_npis = (1234567893, 1245319599, 1679576722)
    mapper = mapper_cls(True)
    input_tuples = []
    for idx, (key_text, npi) in enumerate(zip(tricky_keys, valid_npis, strict=True)):
        mapper.register_binding(idx, key_text, 400 + idx, gen_id)
        input_tuples.append((idx, key_text, npi))
        input_tuples.append((idx, key_text, 1234567890))  # invalid Luhn checksum
    mapper.begin_stream()
    raw_stream = _encode_three_col_copy(input_tuples)
    for offset in range(0, len(raw_stream), 13):
        mapper.feed_copy_bytes(raw_stream[offset : offset + 13])
    copy_bytes, emitted = mapper.drain_copy_bytes()
    assert emitted == len(tricky_keys)
    decoded = _decode_five_col_copy(copy_bytes)
    conn = await asyncpg.connect(dsn)
    try:
        for net_id, provider_sys, provider_id, evidence_id, slot in decoded:
            pg_hash = await conn.fetchval(
                "SELECT encode(sha256(convert_to(jsonb_build_array($1::text,$2::text,'npi',$3::text,$4::integer)::text,'UTF8')),'hex')",
                gen_id,
                tricky_keys[slot],
                provider_id,
                net_id,
            )
            assert provider_sys == "npi"
            assert evidence_id == pg_hash
    finally:
        await conn.close()


async def _seed_stats_reference_tables(conn, ns):
    """Create NUCC, NPI, taxonomy and base-address tables for stats parity tests."""
    await conn.execute(
        f"CREATE TABLE {ns}.nucc_taxonomy(code text, int_code integer, grouping text, classification text, specialization text, display_name text)"
    )
    await conn.execute(
        f"INSERT INTO {ns}.nucc_taxonomy VALUES "
        "('207Q00000X', 100, 'Allopathic & Osteopathic Physicians', 'Family Medicine', NULL, 'Family Medicine'),"
        "('122300000X', 200, 'Dental Providers', 'Dentist', NULL, 'Dentist')"
    )
    await conn.execute(f"CREATE TABLE {ns}.npi(npi bigint PRIMARY KEY, entity_type_code smallint)")
    await conn.execute(
        f"INSERT INTO {ns}.npi VALUES (1234567893, 1), (1245319599, 2), (1679576722, 1), (1992999825, 0)"
    )
    await conn.execute(
        f"CREATE TABLE {ns}.npi_taxonomy(npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text)"
    )
    await conn.execute(
        f"INSERT INTO {ns}.npi_taxonomy VALUES "
        "(1234567893, '207Q00000X', 'Y'), (1234567893, '122300000X', 'N'), (1245319599, '122300000X', 'Y')"
    )
    await conn.execute(f"CREATE TABLE {ns}.base_addr(location_key text PRIMARY KEY, county_fips text)")
    await conn.execute(
        f"INSERT INTO {ns}.base_addr VALUES ('loc_ca', '06037'), ('loc_tx', '48201'), ('loc_null_st', NULL), ('loc_billing', '06037')"
    )


async def _seed_stats_parity_schema(conn, schema_name, cand_id):
    """Create minimal candidate tables exercising all network_stats edge cases."""
    ns = f'"{schema_name}"'
    await conn.execute(f"CREATE SCHEMA {ns}")
    await _seed_stats_reference_tables(conn, ns)
    await conn.execute(
        f"""CREATE TABLE {ns}.network_geo_search(
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, address_key uuid,
            state_name text, zip5 text, postal_code text, type text, taxonomy_array integer[])"""
    )
    addr_1, addr_2 = uuid4(), uuid4()
    await conn.execute(
        f"INSERT INTO {ns}.network_geo_search VALUES "
        "('loc_ca', 1234567893, NULL, $1, 'ca ', '90001', '90001-1234', 'practice', ARRAY[100, 0, NULL]),"
        "('loc_tx', NULL, 1679576722, $1, 'TX', NULL, '770019999', 'site', ARRAY[100]),"
        "('loc_null_st', NULL, NULL, $2, NULL, NULL, NULL, 'primary', ARRAY[200]),"
        "('loc_billing', 1992999825, NULL, $2, 'NY', '10001', '10001', 'billing', ARRAY[100])",
        addr_1,
        addr_2,
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_provider_only_evidence(
            network_id integer, provider_system text, provider_id text, evidence_id text)"""
    )
    await conn.execute(
        f"INSERT INTO {ns}.network_provider_only_evidence VALUES "
        "(10, 'npi', '1234567893', repeat('a', 64)), (10, 'npi', '1245319599', repeat('b', 64))"
    )
    await conn.execute(
        f"""CREATE TABLE {ns}.network_slice_ref(
            network_id integer, office_bucket integer, artifact_candidate_id uuid,
            slice_id uuid, row_count bigint, content_sha256 text)"""
    )
    await conn.execute(f"CREATE TABLE {ns}.network_office_edge(slice_id uuid, location_key text)")
    s1, s2 = uuid4(), uuid4()
    await conn.execute(
        f"INSERT INTO {ns}.network_slice_ref VALUES (10, 0, $1, $2, 3, repeat('1', 64)), (20, 0, $1, $3, 1, repeat('2', 64))",
        cand_id,
        s1,
        s2,
    )
    await conn.execute(
        f"INSERT INTO {ns}.network_office_edge VALUES ($1, 'loc_ca'), ($1, 'loc_tx'), ($1, 'loc_null_st'), ($2, 'loc_billing')",
        s1,
        s2,
    )


async def _snapshot_stats_tables(conn, schema_name):
    ns = f'"{schema_name}"'
    snapshot_by_table = {}
    for tbl, order_cols in (
        (SUMMARY_TABLE, "network_id"),
        (STATE_TABLE, "network_id, state_code"),
        (SPECIALTY_TABLE, "network_id, specialty_id"),
        (STATE_SPECIALTY_TABLE, "network_id, state_code, specialty_id"),
    ):
        entries = await conn.fetch(f"SELECT * FROM {ns}.{tbl} ORDER BY {order_cols}")
        snapshot_by_table[tbl] = [tuple(entry.values()) for entry in entries]
    return snapshot_by_table


@pytest.mark.asyncio
async def test_network_stats_rust_matches_sql_fallback_exactly(monkeypatch):
    """Compare Rust NetworkStatsAggregator against SQL fallback across all 4 stats tables."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if getattr(ptg2_address_canon, "NetworkStatsAggregator", None) is None:
        pytest.skip("NetworkStatsAggregator not compiled in installed wheel")
    dsn = _test_dsn()
    cand_rust, cand_sql = uuid4(), uuid4()
    schema_rust = f"network_candidate_{cand_rust.hex}"
    schema_sql = f"network_candidate_{cand_sql.hex}"
    conn = await asyncpg.connect(dsn)
    try:
        for cand_id, schema_name, use_native in ((cand_rust, schema_rust, True), (cand_sql, schema_sql, False)):
            await _seed_stats_parity_schema(conn, schema_name, cand_id)
            copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
            layout = CompactNetworkLayout(
                CompactAddressRelation(schema_name, "network_slice_ref"),
                CompactAddressRelation(schema_name, "base_addr"),
                (CompactEdgeArtifact(str(cand_id), schema_name),),
                None,
            )
            if not use_native:
                monkeypatch.setattr(stats_mod, "_native_stats_aggregator_cls", lambda: None)
            async with conn.transaction():
                await stats_mod.prepare_network_stats(conn, copy_target, layout)
        rust_tables = await _snapshot_stats_tables(conn, schema_rust)
        sql_tables = await _snapshot_stats_tables(conn, schema_sql)
        assert rust_tables == sql_tables
        assert len(rust_tables[SUMMARY_TABLE]) == 2
        assert len(rust_tables[STATE_TABLE]) == 2
        assert len(rust_tables[SPECIALTY_TABLE]) > 0
        assert len(rust_tables[STATE_SPECIALTY_TABLE]) > 0
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_rust}", "{schema_sql}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_prepare_refs_incremental_rust_matches_sql(monkeypatch):
    """Verify incremental prepare_refs with previous slice refs reuses identical slices in Rust and SQL."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if getattr(ptg2_address_canon, "NetworkSliceRefHasher", None) is None:
        pytest.skip("NetworkSliceRefHasher not compiled in installed wheel")
    dsn = _test_dsn()
    prev_id, rust_id, sql_id = uuid4(), uuid4(), uuid4()
    prev_schema = f"network_candidate_{prev_id.hex}"
    rust_schema = f"network_candidate_{rust_id.hex}"
    sql_schema = f"network_candidate_{sql_id.hex}"
    conn = await asyncpg.connect(dsn)
    try:
        for schema_name in (prev_schema, rust_schema, sql_schema):
            await conn.execute(f'CREATE SCHEMA "{schema_name}"')
            await conn.execute(
                f"""CREATE TABLE "{schema_name}".network_slice_ref(
                    network_id integer, office_bucket integer, artifact_candidate_id uuid,
                    slice_id uuid, row_count bigint, content_sha256 text)"""
            )
        work_table = f'"{prev_schema}".work_facts'
        await conn.execute(
            f'CREATE TABLE {work_table}(network_id integer, location_key text COLLATE "C", office_bucket integer, membership_rows bigint)'
        )
        await conn.execute(
            f"INSERT INTO {work_table} VALUES (1, 'loc_a', 1, 1), (1, 'loc_b', 1, 1), (2, 'loc_c', 2, 1)"
        )
        prev_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(prev_id), prev_schema)
        async with conn.transaction():
            await typed_slice_native.prepare_refs(conn, prev_target, work_table, None)
        await conn.execute(f"INSERT INTO {work_table} VALUES (2, 'loc_d', 2, 1)")
        rust_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(rust_id), rust_schema)
        sql_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(sql_id), sql_schema)
        async with conn.transaction():
            rust_counts = await typed_slice_native.prepare_refs(
                conn, rust_target, work_table, f'"{prev_schema}".network_slice_ref'
            )
        monkeypatch.setattr(typed_slice_native, "_native_slice_ref_hasher_cls", lambda: None)
        async with conn.transaction():
            sql_counts = await typed_slice_native.prepare_refs(
                conn, sql_target, work_table, f'"{prev_schema}".network_slice_ref'
            )
        assert rust_counts == sql_counts == (2, 1)
        rust_rows = await conn.fetch(
            f'SELECT network_id, office_bucket, row_count, content_sha256, artifact_candidate_id=$1 AS is_reused FROM "{rust_schema}".network_slice_ref ORDER BY 1, 2',
            prev_id,
        )
        sql_rows = await conn.fetch(
            f'SELECT network_id, office_bucket, row_count, content_sha256, artifact_candidate_id=$1 AS is_reused FROM "{sql_schema}".network_slice_ref ORDER BY 1, 2',
            prev_id,
        )
        assert [tuple(entry.values()) for entry in rust_rows] == [tuple(entry.values()) for entry in sql_rows]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}", "{rust_schema}", "{sql_schema}" CASCADE')
        await conn.close()


def _sample_native_dispositions():
    """Build deterministic ACA + PTG dispositions for catalog batch parity checks."""
    aca_one = native_aca_source()
    aca_two = native_aca_source()
    aca_two["source_id"] = "aca:20002:2027"
    aca_two["definitions"][0]["issuer_id"] = "20002"
    aca_two["definitions"][0]["plan_id"] = "20002NY0000001"
    aca_two["definitions"][0]["checksum_network"] = 999002
    now = datetime.now(timezone.utc)
    return [
        SimpleNamespace(descriptor=native_catalog_descriptor(src), accepted_at=now)
        for src in (aca_one, aca_two, native_ptg_source())
    ]


async def _run_catalog_stage_mode(conn, ctrl_schema, cat_schema, disps, *, is_batch):
    """Create isolated control and catalog schemas and stage dispositions serially or in batch."""
    pg_user = await conn.fetchval("SELECT current_user")
    await conn.execute(f'CREATE SCHEMA "{ctrl_schema}"')
    await conn.execute(
        f'CREATE TABLE "{ctrl_schema}".network_registry_identity(allocation_key uuid PRIMARY KEY, network_id integer GENERATED BY DEFAULT AS IDENTITY UNIQUE)'
    )
    await conn.execute(
        f'CREATE TABLE "{ctrl_schema}".registry_approved_record(approved_revision bigint, record_kind text, record_key text)'
    )
    await conn.execute(f'CREATE TABLE "{ctrl_schema}".registry_fhir_catalog_snapshot(schema_name text PRIMARY KEY)')
    cat_id = UUID(cat_schema.removeprefix("fhir_catalog_"))
    copy_target = FHIRCatalogTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cat_id), cat_schema)
    snapshot_by_field = {"metadata_generation": "d" * 64, "metadata_approved_revision": 1}
    async with conn.transaction():
        await create_fhir_catalog_candidate(conn, copy_target, loader_role=pg_user, control_schema=ctrl_schema)
        if is_batch:
            return await catalog_prep.stage_native_catalog_sources_batch(
                conn, copy_target, disps, snapshot_by_field, loader_role=pg_user, control_schema=ctrl_schema
            )
        return [
            await catalog_prep.stage_native_catalog_source(
                conn, copy_target, disp, snapshot_by_field, loader_role=pg_user, control_schema=ctrl_schema
            )
            for disp in disps
        ]


@pytest.mark.asyncio
async def test_stage_native_catalog_sources_batch_matches_serial():
    """Verify batched Stage 3 native catalog staging allocates identical IDs and rows as serial staging."""
    dsn = _test_dsn()
    suffix = uuid4().hex[:10]
    ctrl_serial, ctrl_batch = f"cat_ctrl_s_{suffix}", f"cat_ctrl_b_{suffix}"
    cat_serial, cat_batch = "fhir_catalog_" + uuid4().hex, "fhir_catalog_" + uuid4().hex
    disps = _sample_native_dispositions()
    conn = await asyncpg.connect(dsn)
    try:
        serial_receipts = await _run_catalog_stage_mode(conn, ctrl_serial, cat_serial, disps, is_batch=False)
        batch_receipts = await _run_catalog_stage_mode(conn, ctrl_batch, cat_batch, disps, is_batch=True)
        assert batch_receipts == serial_receipts
        for table_name, order_col in (
            ("registry_fhir_catalog_source", "source_generation"),
            ("registry_fhir_catalog_network", "network_id"),
            ("registry_fhir_catalog_binding", "binding_id"),
            ("registry_fhir_catalog_relationship", "relationship_id"),
        ):
            serial_entries = await conn.fetch(f'SELECT * FROM "{cat_serial}".{table_name} ORDER BY {order_col}')
            batch_entries = await conn.fetch(f'SELECT * FROM "{cat_batch}".{table_name} ORDER BY {order_col}')
            assert [
                {col: entry_val for col, entry_val in dict(entry).items() if col != "created_at"}
                for entry in batch_entries
            ] == [
                {col: entry_val for col, entry_val in dict(entry).items() if col != "created_at"}
                for entry in serial_entries
            ]
    finally:
        await conn.execute(
            f'DROP SCHEMA IF EXISTS "{ctrl_serial}", "{ctrl_batch}", "{cat_serial}", "{cat_batch}" CASCADE'
        )
        await conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("is_independent", [True, False])
async def test_materialize_composition_skips_order_idx_only_for_independent(monkeypatch, is_independent):
    """Independent candidates skip the legacy order index while preserving projection_idx."""
    from process import network_phase_transactions as phases
    from process import registry_typed_membership_parity as parity

    cand_id = uuid4()
    schema_name = f"network_candidate_{cand_id.hex}"
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
    source_gens_by_key = {INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE} if is_independent else {}
    candidate_by_field = {
        "candidate_id": cand_id,
        "schema_name": schema_name,
        "state": "open",
        "accepted_rows": 0,
        "source_generations": source_gens_by_key,
    }
    monkeypatch.setattr(comp_stage, "_locked_candidate", AsyncMock(return_value=candidate_by_field))
    monkeypatch.setattr(comp_stage, "_require_open", lambda _cand: None)
    monkeypatch.setattr(comp_stage, "_command_scope", lambda _cand, _cmd: {"effective_rows": 5})
    monkeypatch.setattr(parity, "is_typed_candidate", lambda _cand: True)
    create_order = AsyncMock()
    monkeypatch.setattr(parity, "create_order_index", create_order)

    class _NoopScope:
        async def __aenter__(self):
            return None

        async def __aexit__(self, *_exc):
            return False

    monkeypatch.setattr(phases, "build_settings_scope", lambda _conn, **_kw: _NoopScope())
    executed_statements = []

    async def _exec(sql, *_args):
        executed_statements.append(sql)
        return "INSERT 0 5" if sql.startswith("INSERT INTO ") else "OK"

    conn = SimpleNamespace(
        is_in_transaction=lambda: True,
        execute=AsyncMock(side_effect=_exec),
        fetchval=AsyncMock(return_value=False),
    )
    cmd_stage = SimpleNamespace(remove_rows=0, add_rows=0, add_table="registry_command_add_" + "a" * 32)
    await comp_stage.materialize_registry_composition(conn, copy_target, cmd_stage, control_schema="mrf")
    if is_independent:
        create_order.assert_not_awaited()
        assert any("network_membership_network_idx" in stmt for stmt in executed_statements)
    else:
        create_order.assert_awaited_once()
    assert any("network_membership_projection_idx" in stmt for stmt in executed_statements)


@pytest.mark.asyncio
async def test_native_stats_multi_batch_matches_single_pass_and_sql(monkeypatch):
    """Verify bounded multi-batch NetworkStatsAggregator matches SQL output across all 4 stats tables."""
    ptg2_address_canon = pytest.importorskip("ptg2_address_canon")
    if getattr(ptg2_address_canon, "NetworkStatsAggregator", None) is None:
        pytest.skip("NetworkStatsAggregator not compiled in installed wheel")
    dsn = _test_dsn()
    cand_sql, cand_bat = uuid4(), uuid4()
    schema_sql = f"network_candidate_{cand_sql.hex}"
    schema_bat = f"network_candidate_{cand_bat.hex}"
    conn = await asyncpg.connect(dsn)
    try:
        for cand_id, schema_name, use_batched in ((cand_sql, schema_sql, False), (cand_bat, schema_bat, True)):
            await _seed_stats_parity_schema(conn, schema_name, cand_id)
            copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
            layout = CompactNetworkLayout(
                CompactAddressRelation(schema_name, "network_slice_ref"),
                CompactAddressRelation(schema_name, "base_addr"),
                (CompactEdgeArtifact(str(cand_id), schema_name),),
                None,
            )
            if use_batched:
                monkeypatch.setattr(
                    stats_mod, "_native_stats_aggregator_cls", lambda: ptg2_address_canon.NetworkStatsAggregator
                )
                monkeypatch.setattr(stats_mod, "_NATIVE_BATCH_EDGE_BUDGET", 2)
            else:
                monkeypatch.setattr(stats_mod, "_native_stats_aggregator_cls", lambda: None)
            async with conn.transaction():
                await stats_mod.prepare_network_stats(conn, copy_target, layout)
        assert await _snapshot_stats_tables(conn, schema_bat) == await _snapshot_stats_tables(conn, schema_sql)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_sql}", "{schema_bat}" CASCADE')
        await conn.close()


async def _seed_matched_facts_fixture(conn, schema):
    """Create minimal membership, binding and address tables with one unverified office binding."""
    loc1, loc2 = uuid4(), uuid4()
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    await conn.execute(
        f'CREATE TABLE "{schema}".network_membership('
        "network_id integer NOT NULL, provider_system text NOT NULL, "
        "provider_id text NOT NULL, location_id uuid NOT NULL, evidence_id text NOT NULL)"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".provider_location_binding('
        "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
        "location_key text NOT NULL, entity_type text NOT NULL, entity_id bigint NOT NULL)"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".retained_addresses('
        "location_key text NOT NULL, entity_type text NOT NULL, entity_id bigint NOT NULL)"
    )
    await conn.executemany(
        f'INSERT INTO "{schema}".network_membership VALUES($1,$2,$3,$4,$5)',
        [
            (10, "npi", "1234567893", loc1, "ev-1"),
            (10, "npi", "1234567893", loc1, "ev-2"),
            (20, "npi", "1000000004", loc2, "ev-3"),
        ],
    )
    await conn.executemany(
        f'INSERT INTO "{schema}".provider_location_binding VALUES($1,$2,$3,$4,$5,$6)',
        [
            ("npi", "1234567893", loc1, "office-a", "provider", 1),
            ("npi", "1000000004", loc2, "office-b", "provider", 2),
        ],
    )
    await conn.execute(f'INSERT INTO "{schema}".retained_addresses VALUES($1,$2,$3)', "office-a", "provider", 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("select_bucket", [False, True])
async def test_build_matched_facts_without_order_index_matches_paged_path(select_bucket):
    """Independent candidates without typed_effective_membership_order_idx still complete on unverified/incremental paths."""
    from process.network_typed_slice_native import build_matched_facts
    from process.registry_typed_membership_parity import ORDER

    dsn = _test_dsn()
    schema = f"matched_noidx_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            await _seed_matched_facts_fixture(conn, schema)
            affected = None
            if select_bucket:
                await conn.execute(
                    "CREATE TEMP TABLE changed_buckets ON COMMIT DROP AS "
                    "SELECT 10 AS network_id, (get_byte(sha256(convert_to('office-a','UTF8')),0)&63)::integer AS office_bucket"
                )
                affected = '"changed_buckets"'
            namespace = f'"{schema}"'
            addresses = f'"{schema}".retained_addresses'
            no_idx_counts = await build_matched_facts(
                conn, namespace, addresses, '"work_no_idx"', affected, bindings_verified=False
            )
            no_idx_entries = [
                tuple(entry)
                for entry in await conn.fetch(
                    'SELECT network_id, location_key, office_bucket, membership_rows FROM "work_no_idx" '
                    "ORDER BY network_id, location_key NULLS FIRST"
                )
            ]
            await conn.execute(f'CREATE INDEX ON "{schema}".network_membership({ORDER})')
            paged_counts = await build_matched_facts(
                conn, namespace, addresses, '"work_paged"', affected, bindings_verified=False
            )
            paged_entries = [
                tuple(entry)
                for entry in await conn.fetch(
                    'SELECT network_id, location_key, office_bucket, membership_rows FROM "work_paged" '
                    "ORDER BY network_id, location_key NULLS FIRST"
                )
            ]
            assert no_idx_counts == paged_counts
            assert no_idx_entries == paged_entries
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

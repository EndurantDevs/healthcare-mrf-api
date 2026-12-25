# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity and adversarial tests for parallel publication waves, memory budgeting, and catalog staging."""

from __future__ import annotations

import asyncio
import os
import struct
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.schema import CreateTable

from db.models import EntityAddressUnified
from db.registry_fhir_catalog import TABLES as CATALOG_TABLES
from db.registry_fhir_catalog import table_sql
from process import network_binding_audit_parallel as audit_parallel
from process import network_compact_offices as compact_offices
from process import network_geo_search as geo_search
from process import network_geo_search_parallel as geo_parallel
from process import network_geo_search_staged_parallel as staged_parallel
from process import network_membership_slices as membership_slices
from process import network_phase_transactions as phases
from process import network_stats
from process import network_typed_membership_accounting as accounting
from process import registry_fhir_catalog_store as catalog_store
from process import registry_fhir_catalog_sync as catalog_sync
from process import registry_imported_source_preparation as source_prep
from process import registry_native_provider_source as native_source
from process import registry_typed_source_stage as typed_stage
from process.network_address_projection import PinnedAddressSource
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_membership_copy import MembershipCopyTarget
from tests.test_network_geo_search_loo_postgres import _create_loo_support_tables


def _test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return str(dsn).replace("postgresql+asyncpg://", "postgresql://")


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


@dataclass(frozen=True)
class _WaveFixture:
    base_schema: str
    cand_schema: str
    extra_schema: str
    ctrl_schema: str
    cand_id: str
    extra_id: str


async def _create_eau_table(conn, schema_name: str) -> None:
    model_table = EntityAddressUnified.__table__.to_metadata(MetaData(), schema=schema_name)
    await conn.execute(str(CreateTable(model_table).compile(dialect=dialect())))
    await conn.execute(
        f'ALTER TABLE "{schema_name}".entity_address_unified '
        "ADD COLUMN IF NOT EXISTS global_logit real, "
        "ADD COLUMN IF NOT EXISTS building_key text, "
        "ADD COLUMN IF NOT EXISTS distinct_payer_count smallint, "
        "ADD COLUMN IF NOT EXISTS address_source_mask bigint, "
        "ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb, "
        "ADD COLUMN IF NOT EXISTS county_fips text, "
        "ADD COLUMN IF NOT EXISTS source_count integer"
    )


async def _seed_eau_and_dicts(conn, fx: _WaveFixture, base_count: int = 3000) -> None:
    for schema_name in (fx.base_schema, fx.cand_schema, fx.extra_schema, fx.ctrl_schema):
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await _create_eau_table(conn, fx.base_schema)
    await _create_eau_table(conn, fx.cand_schema)
    await conn.execute(
        f"""INSERT INTO "{fx.base_schema}".entity_address_unified (
            location_key, entity_type, entity_id, npi, entity_name, row_origin, checksum,
            type, address_precision, address_key, lat, long, state_name, city_name, zip5,
            postal_code, first_line, second_line, country_code, county_fips, source_count,
            taxonomy_array, confidence_score, global_logit, building_key, distinct_payer_count,
            address_source_mask, payer_positive_logits
        )
        SELECT
            md5('base:' || i::text), 'npi', (1000000000 + (i % 500))::text, 1000000000 + (i % 500),
            'Wide Padding Clinic ' || repeat('Z', 180) || i::text, 'base', i,
            'practice', 'street',
            (substr(md5('a:' || i::text),1,8)||'-'||substr(md5('a:' || i::text),9,4)||'-'||
             substr(md5('a:' || i::text),13,4)||'-'||substr(md5('a:' || i::text),17,4)||'-'||
             substr(md5('a:' || i::text),21,12))::uuid,
            34.0 + (i % 50) * 0.01, -118.0 + (i % 50) * 0.01,
            CASE WHEN i % 2 = 0 THEN 'CA' ELSE 'NY' END, 'Metro', '90001', '90001',
            i::text || ' Main St', NULL, 'US', '06037', 2,
            ARRAY[101 + (i % 5)], 72, 0.5::real, 'bldg_' || (i % 40)::text, 2::smallint, 1::bigint,
            CASE WHEN i % 2 = 0 THEN jsonb_build_object('payer_a', 0.35) ELSE NULL END
        FROM generate_series(1, $1) i""",
        base_count,
    )
    # Custom-only rows + 2 rows shadowing base keys (one weighted, one unweighted fallback).
    await conn.execute(
        f"""INSERT INTO "{fx.cand_schema}".entity_address_unified (
            location_key, entity_type, entity_id, npi, entity_name, row_origin, checksum,
            type, address_precision, address_key, lat, long, state_name, city_name, zip5,
            postal_code, first_line, second_line, country_code, county_fips, source_count,
            taxonomy_array, confidence_score, global_logit, building_key, distinct_payer_count,
            address_source_mask, payer_positive_logits
        )
        SELECT
            CASE WHEN i = 1 THEN md5('base:2') WHEN i = 2 THEN md5('base:3') ELSE md5('custom:' || i::text) END,
            'npi', (1000000000 + i)::text, 1000000000 + i,
            'Custom Clinic ' || i::text, 'network_custom', 900000 + i,
            'practice', 'street',
            (substr(md5('c:' || i::text),1,8)||'-'||substr(md5('c:' || i::text),9,4)||'-'||
             substr(md5('c:' || i::text),13,4)||'-'||substr(md5('c:' || i::text),17,4)||'-'||
             substr(md5('c:' || i::text),21,12))::uuid,
            37.7, -122.4, 'CA', 'Bay', '94107', '94107', i::text || ' Oak St', NULL, 'US', '06075', 1,
            ARRAY[102], 88, CASE WHEN i = 1 THEN 0.9::real ELSE NULL END,
            CASE WHEN i = 1 THEN 'cbldg_1' ELSE NULL END,
            CASE WHEN i = 1 THEN 3::smallint ELSE 0::smallint END,
            CASE WHEN i = 1 THEN 1::bigint ELSE 0::bigint END,
            CASE WHEN i = 1 THEN jsonb_build_object('payer_b', 0.45) ELSE NULL END
        FROM generate_series(1, 15) i"""
    )
    await conn.execute(f'ANALYZE "{fx.base_schema}".entity_address_unified')
    await conn.execute(f'ANALYZE "{fx.cand_schema}".entity_address_unified')


async def _seed_bindings_and_dicts(conn, fx: _WaveFixture) -> None:
    await conn.execute(
        f"""CREATE TABLE "{fx.cand_schema}".provider_location_binding (
            provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL,
            location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL,
            PRIMARY KEY (provider_system, provider_id, location_id)
        )"""
    )
    await conn.execute(
        f"""INSERT INTO "{fx.cand_schema}".provider_location_binding
        SELECT 'npi', entity_id, address_key, location_key, entity_type, entity_id
        FROM "{fx.base_schema}".entity_address_unified WHERE checksum <= 600
        UNION ALL
        SELECT 'npi', entity_id, address_key, location_key, entity_type, entity_id
        FROM "{fx.cand_schema}".entity_address_unified WHERE location_key NOT IN (md5('base:2'), md5('base:3'))"""
    )
    await conn.execute(
        f'CREATE INDEX typed_office_location_idx ON "{fx.cand_schema}".provider_location_binding '
        "(location_key, provider_system, provider_id)"
    )
    for schema_name, net_pair in ((fx.cand_schema, "ARRAY[1, 2]"), (fx.extra_schema, "ARRAY[2, 3]")):
        await conn.execute(
            f"""CREATE TABLE "{schema_name}".network_office_dict (
                office_id integer PRIMARY KEY, location_key text NOT NULL, network_ids integer[] NOT NULL
            )"""
        )
        await conn.execute(
            f"""INSERT INTO "{schema_name}".network_office_dict (office_id, location_key, network_ids)
            SELECT row_number() OVER (ORDER BY location_key), location_key, {net_pair}
            FROM (
                SELECT location_key FROM "{fx.base_schema}".entity_address_unified WHERE checksum <= 500
                UNION
                SELECT location_key FROM "{fx.cand_schema}".entity_address_unified
            ) keys"""
        )
        await conn.execute(
            f'CREATE UNIQUE INDEX network_office_dict_location_idx ON "{schema_name}".network_office_dict (location_key)'
        )
        await conn.execute(f'ANALYZE "{schema_name}".network_office_dict')
    await _create_loo_support_tables(conn, fx.base_schema, fx.ctrl_schema)
    await conn.execute(
        f"""INSERT INTO "{fx.base_schema}".provider_directory_source (source_id, org_name, api_base)
        VALUES ('src_a', 'Payer A', 'https://a.example.test'), ('src_b', 'Payer B', 'https://b.example.test');
        INSERT INTO "{fx.ctrl_schema}".registry_network_binding (network_id, source_id, archived)
        VALUES (1, 'src_a', false), (2, 'src_b', false), (3, 'src_a', false);
        CREATE TABLE "{fx.cand_schema}".network_slice_ref (
            network_id integer NOT NULL, office_bucket integer NOT NULL,
            artifact_candidate_id uuid NOT NULL, row_count bigint NOT NULL, office_ids integer[] NOT NULL
        );"""
    )
    await conn.execute(
        f"""INSERT INTO "{fx.cand_schema}".network_slice_ref
            (network_id, office_bucket, artifact_candidate_id, row_count, office_ids)
        SELECT n.network_id, 0, $1::uuid, count(*)::bigint, array_agg(d.office_id ORDER BY d.office_id)
        FROM "{fx.cand_schema}".network_office_dict d
        CROSS JOIN LATERAL unnest(d.network_ids) AS n(network_id)
        GROUP BY 1""",
        UUID(fx.cand_id),
    )


@asynccontextmanager
async def _wave_fixture(dsn: str):
    tag = uuid4().hex[:8]
    cand_uuid, extra_uuid = uuid4(), uuid4()
    fx = _WaveFixture(
        base_schema=f"test_par_base_{tag}",
        cand_schema=f"network_candidate_{cand_uuid.hex}",
        extra_schema=f"network_candidate_{extra_uuid.hex}",
        ctrl_schema=f"test_par_ctrl_{tag}",
        cand_id=str(cand_uuid),
        extra_id=str(extra_uuid),
    )
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_eau_and_dicts(conn, fx)
        await _seed_bindings_and_dicts(conn, fx)
        yield conn, fx
    finally:
        for sc in (fx.base_schema, fx.cand_schema, fx.extra_schema, fx.ctrl_schema):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{sc}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_disable_coordinator_timeouts_clears_transaction_and_idle_timeouts():
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction(isolation="repeatable_read"):
            await conn.execute("SET LOCAL idle_in_transaction_session_timeout = '150ms'")
            has_tx_timeout = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name = 'transaction_timeout')"
            )
            if has_tx_timeout:
                await conn.execute("SET LOCAL transaction_timeout = '150ms'")
            await phases.disable_coordinator_timeouts(conn)
            assert await conn.fetchval("SHOW idle_in_transaction_session_timeout") == "0"
            if has_tx_timeout:
                assert await conn.fetchval("SHOW transaction_timeout") == "0"
            await asyncio.sleep(0.22)
            assert await conn.fetchval("SELECT 1") == 1
        # Verify snapshot-free SET LOCAL leaves backend_xmin NULL on a fresh REPEATABLE READ transaction.
        inspector = await asyncpg.connect(dsn)
        try:
            async with conn.transaction(isolation="repeatable_read"):
                await phases.disable_coordinator_timeouts(conn)
                backend_xmin = await inspector.fetchval(
                    "SELECT backend_xmin FROM pg_stat_activity WHERE pid = $1",
                    conn.get_server_pid(),
                )
                assert backend_xmin is None
        finally:
            await inspector.close()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_disabled_coordinator_timeouts_stay_off_after_a_phase_commit():
    conn = await asyncpg.connect(_test_dsn())
    try:
        await conn.execute("SET idle_in_transaction_session_timeout = '10min'")
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await phases.commit_phase(conn)
            assert await conn.fetchval("SHOW idle_in_transaction_session_timeout") == "10min"
            await phases.disable_coordinator_timeouts(conn)
            await phases.commit_phase(conn)
            assert await conn.fetchval("SHOW idle_in_transaction_session_timeout") == "0"
        assert await conn.fetchval("SHOW idle_in_transaction_session_timeout") == "10min"
    finally:
        await conn.close()


async def _assert_audit_declines_when_blocked(conn, dsn: str, bindings_sql: str, addr_sql: str, office_sources) -> None:
    """Confirm held-phase and read-only transactions fall back cleanly from parallel audit."""
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            with phases.held_phase(conn):
                assert (
                    await audit_parallel.audit_bindings_parallel_ctid(
                        conn, bindings_sql, addr_sql, compact_offices.OfficeRepin(conn, office_sources)
                    )
                    is None
                )
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            assert (
                await audit_parallel.audit_bindings_parallel_ctid(
                    conn, bindings_sql, addr_sql, compact_offices.OfficeRepin(conn, office_sources)
                )
                is None
            )


async def _run_audit_pair(conn, dsn: str, bindings_sql: str, addr_sql: str, office_sources, monkeypatch):
    """Run serial and spied parallel binding audits and return (serial, parallel, spied_outcomes)."""
    spied_outcomes: list[tuple[int, bool] | None] = []
    orig_audit = audit_parallel.audit_bindings_parallel_ctid

    async def _spied_audit(*args, **kwargs):
        outcome = await orig_audit(*args, **kwargs)
        spied_outcomes.append(outcome)
        return outcome

    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        serial_res = await accounting._orphan_bindings_audit(
            conn, bindings_sql, addr_sql, compact_offices.OfficeRepin(conn, office_sources)
        )
    monkeypatch.setattr(audit_parallel, "audit_bindings_parallel_ctid", _spied_audit)
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            parallel_res = await accounting._orphan_bindings_audit(
                conn, bindings_sql, addr_sql, compact_offices.OfficeRepin(conn, office_sources)
            )
    monkeypatch.undo()
    return serial_res, parallel_res, spied_outcomes


@pytest.mark.asyncio
async def test_parallel_binding_audit_matches_serial_with_orphans_duplicates_and_fallbacks(monkeypatch):
    """Verify parallel ctid-wave binding audit matches serial across clean, dirty, and fallback paths."""
    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        office_sources = compact_offices.CompactOfficeSources(
            PinnedAddressSource(fx.base_schema, "entity_address_unified", "ed-1"),
            CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
        )
        bindings_sql = f'"{fx.cand_schema}".provider_location_binding'
        addr_sql = compact_offices.compact_bound_office_sql(office_sources)

        serial_clean, parallel_clean, clean_spied = await _run_audit_pair(
            conn, dsn, bindings_sql, addr_sql, office_sources, monkeypatch
        )
        assert clean_spied == [(0, False)]
        assert parallel_clean == serial_clean == (0, True)
        await _assert_audit_declines_when_blocked(conn, dsn, bindings_sql, addr_sql, office_sources)

        dup_row = await conn.fetchrow(
            f'SELECT location_key, entity_type, entity_id FROM "{fx.base_schema}".entity_address_unified '
            "WHERE location_key = md5('base:2')"
        )
        await conn.execute(
            f'UPDATE "{fx.cand_schema}".entity_address_unified SET entity_type = $1, entity_id = $2 '
            "WHERE location_key = md5('base:2')",
            dup_row["entity_type"],
            dup_row["entity_id"],
        )
        await conn.execute(
            f"""INSERT INTO "{fx.cand_schema}".provider_location_binding VALUES
            ('npi', '1999999984', '00000000-0000-0000-0000-000000000001', md5('missing:1'), 'npi', '1999999984'),
            ('npi', '1999999984', '00000000-0000-0000-0000-000000000002', md5('missing:1'), 'npi', '1999999984')"""
        )
        serial_dirty, parallel_dirty, dirty_spied = await _run_audit_pair(
            conn, dsn, bindings_sql, addr_sql, office_sources, monkeypatch
        )
        assert dirty_spied == [(2, True)]
        assert parallel_dirty == serial_dirty == (2, False)
        leftovers = await conn.fetchval(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname LIKE '_binding_audit_%'",
            fx.cand_schema,
        )
        assert leftovers == 0


async def _seed_aggregate_audit_edges(conn, fx: _WaveFixture) -> None:
    """Add distinct-triple same-location_key and network_custom-shadowed rows without exact duplicates."""
    base_row = await conn.fetchrow(
        f'SELECT location_key, entity_type, entity_id FROM "{fx.base_schema}".entity_address_unified '
        "WHERE location_key = md5('base:3')"
    )
    await conn.execute(
        f'UPDATE "{fx.cand_schema}".entity_address_unified '
        "SET entity_type = $1, entity_id = 'different-entity' WHERE location_key = $2",
        base_row["entity_type"],
        base_row["location_key"],
    )
    await conn.execute(
        f'INSERT INTO "{fx.cand_schema}".provider_location_binding VALUES '
        "('npi', '1999999985', '00000000-0000-0000-0000-000000000003', $1, $2, 'different-entity')",
        base_row["location_key"],
        base_row["entity_type"],
    )
    shadowed = await conn.fetchrow(
        f'SELECT location_key, entity_type, entity_id FROM "{fx.base_schema}".entity_address_unified '
        "WHERE location_key = md5('base:4')"
    )
    await conn.execute(
        f"UPDATE \"{fx.base_schema}\".entity_address_unified SET row_origin = 'network_custom' WHERE location_key = $1",
        shadowed["location_key"],
    )
    await conn.execute(
        f'INSERT INTO "{fx.cand_schema}".entity_address_unified '
        f'SELECT * FROM "{fx.base_schema}".entity_address_unified WHERE location_key = $1 '
        "ON CONFLICT (location_key) DO UPDATE SET entity_type = EXCLUDED.entity_type, "
        "entity_id = EXCLUDED.entity_id, row_origin = 'network_custom'",
        shadowed["location_key"],
    )
    await conn.execute(
        f'INSERT INTO "{fx.cand_schema}".provider_location_binding VALUES '
        "('npi', '1999999986', '00000000-0000-0000-0000-000000000004', $1, $2, $3)",
        shadowed["location_key"],
        shadowed["entity_type"],
        shadowed["entity_id"],
    )
    await conn.execute(f"DELETE FROM \"{fx.cand_schema}\".entity_address_unified WHERE location_key = md5('base:2')")


@pytest.mark.asyncio
async def test_aggregate_binding_audit_edge_cases_and_grouped_fallback(monkeypatch):
    """Verify aggregate fast path handles distinct triples, network_custom overlap, and non-unique fallback."""
    from process import network_ctid_waves as ctid_waves

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_aggregate_audit_edges(conn, fx)
        office_sources = compact_offices.CompactOfficeSources(
            PinnedAddressSource(fx.base_schema, "entity_address_unified", "ed-1"),
            CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
        )
        bindings_sql = f'"{fx.cand_schema}".provider_location_binding'
        addr_sql = compact_offices.compact_bound_office_sql(office_sources)
        created_hits: list[bool] = []
        orig_create = audit_parallel._create_audit_scratch_tables

        async def _spied_create(*args, **kwargs):
            created_hits.append(bool(kwargs.get("should_create_hits")))
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(audit_parallel, "_create_audit_scratch_tables", _spied_create)
        serial_res, agg_res, agg_spied = await _run_audit_pair(
            conn, dsn, bindings_sql, addr_sql, office_sources, monkeypatch
        )
        assert created_hits == [False]
        assert agg_spied == [(0, False)]
        assert agg_res == serial_res == (0, True)

        # Verify grouped-hits fallback runs and agrees when custom lacks an immediate unique index.
        await conn.execute(
            f'ALTER TABLE "{fx.cand_schema}".entity_address_unified DROP CONSTRAINT entity_address_unified_pkey'
        )
        created_hits.clear()
        monkeypatch.setattr(audit_parallel, "_create_audit_scratch_tables", _spied_create)
        serial_fb, fb_res, fb_spied = await _run_audit_pair(
            conn, dsn, bindings_sql, addr_sql, office_sources, monkeypatch
        )
        assert created_hits == [True]
        assert fb_spied == [(0, False)]
        assert fb_res == serial_fb == (0, True)

        empty_metrics = ctid_waves.wave_timing_metrics(
            ctid_waves.CtidWaveOutcome(
                used_parallel=True,
                final_base=CompactAddressRelation(fx.base_schema, "entity_address_unified"),
            )
        )
        assert empty_metrics == {"gap_ms": 0, "max_wave_ms": 0, "p95_wave_ms": 0, "shards": 0, "waves": 0}
        sample_metrics = ctid_waves.wave_timing_metrics(
            ctid_waves.CtidWaveOutcome(
                used_parallel=True,
                final_base=CompactAddressRelation(fx.base_schema, "entity_address_unified"),
                shard_counts=(10, 20, 30),
                wave_durations_s=tuple(i * 0.1 for i in range(1, 21)),
                total_gap_s=1.25,
            )
        )
        assert sample_metrics == {"gap_ms": 1250, "max_wave_ms": 2000, "p95_wave_ms": 1900, "shards": 3, "waves": 20}


@pytest.mark.asyncio
async def test_aggregate_binding_audit_rejects_deferrable_unique_index(monkeypatch):
    """Ensure a DEFERRABLE unique index (indimmediate=false) falls back to grouped hits."""
    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await conn.execute(
            f'ALTER TABLE "{fx.cand_schema}".entity_address_unified '
            "DROP CONSTRAINT entity_address_unified_pkey, "
            "ADD CONSTRAINT entity_address_unified_pkey PRIMARY KEY (location_key) DEFERRABLE INITIALLY DEFERRED"
        )
        office_sources = compact_offices.CompactOfficeSources(
            PinnedAddressSource(fx.base_schema, "entity_address_unified", "ed-1"),
            CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
        )
        bindings_sql = f'"{fx.cand_schema}".provider_location_binding'
        addr_sql = compact_offices.compact_bound_office_sql(office_sources)
        created_hits: list[bool] = []
        orig_create = audit_parallel._create_audit_scratch_tables

        async def _spied_create(*args, **kwargs):
            created_hits.append(bool(kwargs.get("should_create_hits")))
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(audit_parallel, "_create_audit_scratch_tables", _spied_create)
        serial_res, parallel_res, spied = await _run_audit_pair(
            conn, dsn, bindings_sql, addr_sql, office_sources, monkeypatch
        )
        assert created_hits == [True]
        assert spied == [(0, False)]
        assert parallel_res == serial_res == (0, True)


async def _assert_geo_search_layout_parity(conn, dsn: str, fx: _WaveFixture, copy_target, layout, monkeypatch) -> None:
    """Assert parallel ctid-wave geo staging executes, matches serial output, and cleans up net_agg."""
    parallel_counts: list[int | None] = []
    orig_parallel = staged_parallel.populate_staged_geo_search_parallel

    async def _spied_parallel(*args, **kwargs):
        count = await orig_parallel(*args, **kwargs)
        parallel_counts.append(count)
        return count

    monkeypatch.setattr(staged_parallel, "populate_staged_geo_search_parallel", _spied_parallel)
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            par_desc = await geo_search.prepare_network_geo_search(
                conn, copy_target, layout, control_schema=fx.ctrl_schema
            )
    monkeypatch.undo()
    assert len(parallel_counts) == 1 and parallel_counts[0] is not None and parallel_counts[0] > 0
    par_rows = await conn.fetchval(
        f"SELECT md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY location_key)) "
        f'FROM "{fx.cand_schema}".network_geo_search t'
    )

    async def _skip_parallel(*_args, **_kwargs):
        return None

    monkeypatch.setattr(staged_parallel, "populate_staged_geo_search_parallel", _skip_parallel)
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            ser_desc = await geo_search.prepare_network_geo_search(
                conn, copy_target, layout, control_schema=fx.ctrl_schema
            )
    monkeypatch.undo()
    ser_rows = await conn.fetchval(
        f"SELECT md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY location_key)) "
        f'FROM "{fx.cand_schema}".network_geo_search t'
    )
    assert par_desc["row_count"] == ser_desc["row_count"]
    assert par_desc["sha256"] == ser_desc["sha256"]
    assert par_rows == ser_rows
    leftover_agg = await conn.fetchval(
        "SELECT to_regclass($1::text) IS NOT NULL",
        f'"{fx.cand_schema}".{staged_parallel.NET_AGG_TABLE}',
    )
    assert leftover_agg is False


@pytest.mark.asyncio
async def test_parallel_geo_search_staged_matches_serial_single_and_multi_artifact(monkeypatch):
    """Verify parallel geo_search staging matches serial across single-artifact v2 and multi-artifact v1."""
    assert staged_parallel._STAGED_WAVE_CONFIG.worker_count == 6
    assert staged_parallel._STAGED_WAVE_CONFIG.wave_shards == 24
    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        copy_target = MembershipCopyTarget(
            str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), fx.cand_id, fx.cand_schema
        )
        v2_layout = bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(fx.cand_schema, "network_slice_ref"),
                CompactAddressRelation(fx.base_schema, "entity_address_unified"),
                (CompactEdgeArtifact(fx.cand_id, fx.cand_schema),),
                CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
            ),
            2,
            has_dict_network_ids=True,
        )
        await _assert_geo_search_layout_parity(conn, dsn, fx, copy_target, v2_layout, monkeypatch)

        await conn.execute(
            f"""DROP TABLE "{fx.cand_schema}".network_slice_ref;
            CREATE TABLE "{fx.cand_schema}".network_slice_ref (
                slice_id integer NOT NULL, office_bucket integer NOT NULL,
                artifact_candidate_id uuid NOT NULL, network_id integer NOT NULL
            );
            INSERT INTO "{fx.cand_schema}".network_slice_ref
            SELECT 1, b, '{fx.cand_id}'::uuid, n FROM generate_series(0, 63) b, unnest(ARRAY[1, 2]) n
            UNION ALL
            SELECT 2, b, '{fx.extra_id}'::uuid, n FROM generate_series(0, 63) b, unnest(ARRAY[2, 3]) n;
            CREATE TABLE "{fx.cand_schema}".network_office_edge (slice_id integer NOT NULL, location_key text NOT NULL);
            INSERT INTO "{fx.cand_schema}".network_office_edge
            SELECT 1, location_key FROM "{fx.cand_schema}".network_office_dict;
            CREATE INDEX ON "{fx.cand_schema}".network_office_edge (location_key);
            CREATE TABLE "{fx.extra_schema}".network_office_edge (slice_id integer NOT NULL, location_key text NOT NULL);
            INSERT INTO "{fx.extra_schema}".network_office_edge
            SELECT 2, location_key FROM "{fx.extra_schema}".network_office_dict;
            CREATE INDEX ON "{fx.extra_schema}".network_office_edge (location_key);"""
        )
        v1_artifacts = tuple(
            sorted(
                (CompactEdgeArtifact(fx.cand_id, fx.cand_schema), CompactEdgeArtifact(fx.extra_id, fx.extra_schema)),
                key=lambda item: item.candidate_id,
            )
        )
        v1_layout = bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(fx.cand_schema, "network_slice_ref"),
                CompactAddressRelation(fx.base_schema, "entity_address_unified"),
                v1_artifacts,
                CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
            ),
            1,
        )
        await _assert_geo_search_layout_parity(conn, dsn, fx, copy_target, v1_layout, monkeypatch)


@pytest.mark.asyncio
async def test_sparse_loo_coverage_accepts_zero_inserted_and_rejects_short_scan():
    dsn = _test_dsn()
    tag = uuid4().hex[:8]
    schema_name = f"test_loo_cov_{tag}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        loo_table = f'"{schema_name}".network_geo_search_loo_scores'
        await conn.execute(
            f"CREATE UNLOGGED TABLE {loo_table} ("
            "location_key text NOT NULL, network_scores smallint[] NOT NULL, max_network_score smallint NOT NULL)"
        )
        # Sparse shard with 0 eligible rows inserted must pass when scanned count matches.
        await geo_parallel._verify_and_analyze_loo_scores(
            conn, loo_table, total_scanned=500, expected_staged_rows=500, total_inserted=0
        )
        # Missing scanned rows must raise RuntimeError and drop the scratch table.
        with pytest.raises(RuntimeError, match="Parallel LOO coverage mismatch"):
            await geo_parallel._verify_and_analyze_loo_scores(
                conn, loo_table, total_scanned=499, expected_staged_rows=500, total_inserted=0
            )
        assert await conn.fetchval("SELECT to_regclass($1::text)", loo_table) is None
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@dataclass
class _BudgetTelemetry:
    active_heavy: int = 0
    max_heavy: int = 0
    total_active: int = 0
    max_total_active: int = 0


@pytest.mark.asyncio
async def test_weighted_memory_budget_caps_giants_aca_preserves_fifo_and_aborts():
    """Verify weighted budget caps giant/ACA overlap, preserves FIFO ordering, and unblocks on abort."""
    budget = source_prep._WeightedMemoryBudget(3)
    telemetry = _BudgetTelemetry()
    started_labels: list[str] = []

    async def run_job(label: str, weight: int, delay: float) -> None:
        async with budget.reserve(weight):
            started_labels.append(label)
            telemetry.total_active += 1
            telemetry.max_total_active = max(telemetry.max_total_active, telemetry.total_active)
            if weight >= 2:
                telemetry.active_heavy += 1
                telemetry.max_heavy = max(telemetry.max_heavy, telemetry.active_heavy)
            try:
                await asyncio.sleep(delay)
            finally:
                telemetry.total_active -= 1
                if weight >= 2:
                    telemetry.active_heavy -= 1

    await asyncio.gather(
        run_job("giant-1", 2, 0.03),
        run_job("small-1", 1, 0.03),
        run_job("aca-batch", 2, 0.02),
        run_job("small-2", 1, 0.01),
        run_job("oversize", 5, 0.01),
    )
    assert telemetry.max_heavy == 1
    assert telemetry.max_total_active == 2
    assert started_labels.index("aca-batch") < started_labels.index("small-2")
    assert "oversize" in started_labels

    # Cancellation / abort must release weight and wake blocked waiters cleanly.
    holder_entered = asyncio.Event()
    release_holder = asyncio.Event()

    async def hold_budget():
        async with budget.reserve(3):
            holder_entered.set()
            await release_holder.wait()

    holder = asyncio.create_task(hold_budget())
    await holder_entered.wait()
    waiter = asyncio.create_task(run_job("blocked", 2, 0.0))
    await asyncio.sleep(0.01)
    await budget.abort()
    with pytest.raises(source_prep._BudgetAbortedError):
        await waiter
    release_holder.set()
    await holder


@pytest.mark.asyncio
async def test_aca_binary_demuxer_ordered_matches_interleaved_rust_and_python(monkeypatch):
    header = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
    trailer = b"\xff\xff"

    def encode_stream(tuples: list[tuple[int, bytes, int]]) -> bytes:
        buf = bytearray(header)
        for slot, key, npi in tuples:
            buf.extend(struct.pack("!hiIi", 3, 4, slot, len(key)))
            buf.extend(key)
            buf.extend(struct.pack("!iq", 8, npi))
        buf.extend(trailer)
        return bytes(buf)

    stream = encode_stream(
        [
            (1, b"ACA/1/a", 1234567893),
            (1, b"ACA/1/b", 1245319599),
            (3, b"ACA/3/c", 1679576722),
        ]
    )

    async def run_mode(ordered: bool):
        demuxer = native_source._ACABinaryDemuxer(5, ordered=ordered)
        try:
            for offset in range(0, len(stream), 11):
                await demuxer.consume(stream[offset : offset + 11])
            summaries = demuxer.finish()
            slot_bytes = []
            for idx in range(5):
                reader = demuxer.spools[idx].spool
                first = reader.read()
                reader.seek(0)
                second = reader.read()
                assert first == second
                slot_bytes.append(first)
            return summaries, slot_bytes
        finally:
            demuxer.close_all()

    rust_inter, rust_inter_bytes = await run_mode(False)
    rust_ord, rust_ord_bytes = await run_mode(True)
    assert rust_ord == rust_inter
    assert rust_ord_bytes == rust_inter_bytes

    # Out-of-order stream must raise in ordered mode (Rust).
    bad_stream = encode_stream([(2, b"ACA/2/x", 1234567893), (1, b"ACA/1/y", 1245319599)])
    bad_demux = native_source._ACABinaryDemuxer(4, ordered=True)
    try:
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            await bad_demux.consume(bad_stream)
    finally:
        bad_demux.close_all()

    # Verify identical behavior in Python fallback mode as well.
    monkeypatch.setattr(native_source, "_native_extension_class", lambda _name: None)
    py_ord, py_ord_bytes = await run_mode(True)
    assert py_ord == rust_inter
    assert py_ord_bytes == rust_inter_bytes


async def _seed_network_stats_reference_tables(conn, fx: _WaveFixture) -> None:
    """Populate npi, nucc_taxonomy, npi_taxonomy with fallback duplicates, and provider-only rows."""
    await conn.execute(
        f"""CREATE TABLE "{fx.base_schema}".npi (npi bigint PRIMARY KEY, entity_type_code smallint);
        INSERT INTO "{fx.base_schema}".npi
        SELECT DISTINCT npi, (1 + (npi % 2))::smallint FROM "{fx.base_schema}".entity_address_unified
        UNION ALL VALUES (1999999984, 1::smallint);
        CREATE TABLE "{fx.base_schema}".nucc_taxonomy (
            code text PRIMARY KEY, int_code integer, grouping text,
            classification text, specialization text, display_name text
        );
        INSERT INTO "{fx.base_schema}".nucc_taxonomy VALUES
            ('207Q00000X', 101, 'Allopathic', 'Family Medicine', NULL, 'Family Med'),
            ('207R00000X', 102, 'Allopathic', 'Internal Medicine', NULL, 'Internal Med'),
            ('208D00000X', 103, 'Allopathic', 'General Practice', NULL, 'General');
        CREATE TABLE "{fx.base_schema}".npi_taxonomy (
            npi bigint NOT NULL, healthcare_provider_taxonomy_code text NOT NULL,
            healthcare_provider_primary_taxonomy_switch text NOT NULL
        );
        INSERT INTO "{fx.base_schema}".npi_taxonomy
        SELECT npi, '207Q00000X', CASE WHEN npi % 3 = 0 THEN 'N' ELSE 'Y' END
        FROM "{fx.base_schema}".npi
        UNION ALL
        SELECT npi, '207Q00000X', 'N' FROM "{fx.base_schema}".npi WHERE npi % 3 = 0;
        CREATE TABLE "{fx.cand_schema}".network_provider_only_evidence (
            network_id integer NOT NULL, provider_system text NOT NULL, provider_id text NOT NULL
        );
        INSERT INTO "{fx.cand_schema}".network_provider_only_evidence
        SELECT 1 + (i % 2), 'npi', (1000000000 + i)::text FROM generate_series(1, 50) i
        UNION ALL VALUES (1, 'npi', '1999999984');"""
    )


@pytest.mark.asyncio
async def test_network_stats_parallel_indexes_and_fallback_taxonomy_parity():
    """Verify parallel network_stats indexes and fallback taxonomy handling match serial bit-for-bit."""
    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target = MembershipCopyTarget(
            str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), fx.cand_id, fx.cand_schema
        )
        layout = bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(fx.cand_schema, "network_slice_ref"),
                CompactAddressRelation(fx.base_schema, "entity_address_unified"),
                (CompactEdgeArtifact(fx.cand_id, fx.cand_schema),),
                CompactAddressRelation(fx.cand_schema, "entity_address_unified"),
            ),
            2,
            has_dict_network_ids=True,
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await geo_search.prepare_network_geo_search(conn, copy_target, layout, control_schema=fx.ctrl_schema)
            ser_desc = await network_stats.prepare_network_stats(conn, copy_target, layout)
        ser_summary = await conn.fetchval(
            f"SELECT md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY network_id)) "
            f'FROM "{fx.cand_schema}".network_stats_summary t'
        )
        with phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                par_desc = await network_stats.prepare_network_stats(conn, copy_target, layout)
        par_summary = await conn.fetchval(
            f"SELECT md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY network_id)) "
            f'FROM "{fx.cand_schema}".network_stats_summary t'
        )
        assert par_desc["sha256"] == ser_desc["sha256"]
        assert par_summary == ser_summary
        net1_row = await conn.fetchrow(
            f"SELECT total_npi_count, provider_only_npi_count "
            f'FROM "{fx.cand_schema}".network_stats_summary WHERE network_id = 1'
        )
        net2_row = await conn.fetchrow(
            f"SELECT total_npi_count, provider_only_npi_count "
            f'FROM "{fx.cand_schema}".network_stats_summary WHERE network_id = 2'
        )
        assert net1_row is not None and net2_row is not None
        assert int(net1_row["provider_only_npi_count"]) == 1
        assert int(net2_row["provider_only_npi_count"]) == 0
        assert int(net1_row["total_npi_count"]) == int(net2_row["total_npi_count"]) + 1
        leftover_stage = await conn.fetchval(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname LIKE '_stats_%'",
            fx.cand_schema,
        )
        assert leftover_stage == 0


@pytest.mark.asyncio
async def test_catalog_transient_staging_indexes_lifecycle_and_resume_cleanup():
    dsn = _test_dsn()
    tag = uuid4().hex[:8]
    schema_name = f"test_cat_stage_{tag}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        for table in CATALOG_TABLES:
            await conn.execute(table_sql(f'"{schema_name}"', table)[0])

        async def _staging_idx_count() -> int:
            return int(
                await conn.fetchval(
                    "SELECT count(*) FROM pg_indexes WHERE schemaname = $1 AND indexname LIKE '_staging_rel_%'",
                    schema_name,
                )
            )

        # Normal exit drops both transient indexes.
        async with catalog_sync._transient_relationship_staging_indexes(conn, schema_name, is_incremental=True):
            assert await _staging_idx_count() == 2
        assert await _staging_idx_count() == 0

        # Exception exit also cleans up both transient indexes.
        with pytest.raises(RuntimeError, match="injected"):
            async with catalog_sync._transient_relationship_staging_indexes(conn, schema_name, is_incremental=True):
                assert await _staging_idx_count() == 2
                raise RuntimeError("injected")
        assert await _staging_idx_count() == 0

        # Simulated hard crash leaving staging indexes behind: defensive cleanup drops them.
        await conn.execute(
            f'CREATE INDEX _staging_rel_source_gen_idx ON "{schema_name}".registry_fhir_catalog_relationship (source_generation)'
        )
        await conn.execute(
            f'CREATE INDEX _staging_rel_binding_idx ON "{schema_name}".registry_fhir_catalog_relationship (binding_id)'
        )
        assert await _staging_idx_count() == 2
        async with conn.transaction():
            await catalog_store._prepare_index_build_session(conn, f'"{schema_name}"')
        assert await _staging_idx_count() == 0
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_single_pass_bindings_consolidation_and_office_collision():
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            await conn.execute(
                "CREATE TEMP TABLE pg_temp.src_b1 ("
                "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
                "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL)"
            )
            await conn.execute("CREATE TEMP TABLE pg_temp.src_b2 (LIKE pg_temp.src_b1)")
            loc_1 = str(UUID(int=101))
            loc_2 = str(UUID(int=102))
            await conn.execute(
                "INSERT INTO pg_temp.src_b1 VALUES ('npi','1234567893',$1,'lk_a','npi','1234567893')", loc_1
            )
            await conn.execute(
                "INSERT INTO pg_temp.src_b2 VALUES "
                "('npi','1234567893',$1,'lk_a','npi','1234567893'),"
                "('npi','1245319599',$2,'lk_b','npi','1245319599')",
                loc_1,
                loc_2,
            )
            merged_name = await typed_stage._bindings(conn, ["pg_temp.src_b1", "pg_temp.src_b2"])
            assert await conn.fetchval(f'SELECT count(*) FROM pg_temp."{merged_name}"') == 2

            # Collision: two distinct location_keys for identical (provider_system, provider_id, location_id).
            await conn.execute(
                "INSERT INTO pg_temp.src_b1 VALUES ('npi','1234567893',$1,'lk_a','npi','1234567893')", loc_1
            )
            await conn.execute(
                "INSERT INTO pg_temp.src_b2 VALUES ('npi','1234567893',$1,'lk_other','npi','1234567893')", loc_1
            )
            with pytest.raises(ValueError, match="office_collision"):
                await typed_stage._bindings(conn, ["pg_temp.src_b1", "pg_temp.src_b2"])
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_office_dict_indexes_match_serial_contract():
    dsn = _test_dsn()
    par_uuid, ser_uuid = uuid4(), uuid4()
    schema_par = f"network_candidate_{par_uuid.hex}"
    schema_ser = f"network_candidate_{ser_uuid.hex}"
    conn = await asyncpg.connect(dsn)
    try:
        for sc in (schema_par, schema_ser):
            await conn.execute(f'CREATE SCHEMA "{sc}"')
            await conn.execute(
                f'CREATE TABLE "{sc}".network_slice_ref (network_id integer, office_bucket integer);'
                f'CREATE TABLE "{sc}".network_office_dict (office_id integer NOT NULL, location_key text NOT NULL, network_ids integer[] NOT NULL);'
                f'INSERT INTO "{sc}".network_office_dict SELECT i, md5(i::text), ARRAY[1] FROM generate_series(1, 200) i'
            )
        target_par = MembershipCopyTarget(
            str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), str(par_uuid), schema_par
        )
        target_ser = MembershipCopyTarget(
            str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), str(ser_uuid), schema_ser
        )
        with phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await membership_slices._finish_slice_relations(conn, target_par, None, independent=True)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await membership_slices._finish_slice_relations(conn, target_ser, None, independent=True)

        async def _idx_defs(schema_name: str):
            idx_records = await conn.fetch(
                "SELECT indexname, replace(indexdef, $1, '<SCHEMA>') AS norm_def "
                "FROM pg_indexes WHERE schemaname = $1 AND tablename = 'network_office_dict' ORDER BY indexname",
                schema_name,
            )
            return [(rec["indexname"], rec["norm_def"]) for rec in idx_records]

        par_defs = await _idx_defs(schema_par)
        ser_defs = await _idx_defs(schema_ser)
        assert par_defs == ser_defs
        assert [name for name, _ in par_defs] == ["network_office_dict_location_idx", "network_office_dict_pkey"]
    finally:
        for sc in (schema_par, schema_ser):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{sc}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_ctid_wave_follows_rotated_address_heap_mid_wave(monkeypatch):
    from process import network_ctid_waves as ctid_waves

    dsn = _test_dsn()
    tag = uuid4().hex[:8]
    schema_name = f"test_wave_rot_{tag}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(
            f'CREATE TABLE "{schema_name}".heap_v1 (id integer NOT NULL, pad text NOT NULL);'
            f"INSERT INTO \"{schema_name}\".heap_v1 SELECT i, repeat('X', 300) FROM generate_series(1, 2000) i;"
            f'CREATE UNLOGGED TABLE "{schema_name}".collected (id integer NOT NULL);'
        )
        pre_rotation_counts: list[int] = []

        async def _rotating_phase_heap(connection, relation):
            if relation.table_name != "heap_v1":
                return relation
            ext_conn = await asyncpg.connect(dsn)
            try:
                committed_rows = int(await ext_conn.fetchval(f'SELECT count(*) FROM "{schema_name}".collected') or 0)
                if committed_rows == 0:
                    return relation
                # Execute atomic cutover rename on an external connection between completed waves (proves 0 lock hold!).
                if await ext_conn.fetchval(f"SELECT to_regclass('\"{schema_name}\".heap_v1_retained') IS NULL"):
                    pre_rotation_counts.append(committed_rows)
                    await ext_conn.execute(f'ALTER TABLE "{schema_name}".heap_v1 RENAME TO heap_v1_retained')
            finally:
                await ext_conn.close()
            return CompactAddressRelation(schema_name, "heap_v1_retained")

        monkeypatch.setattr(ctid_waves, "phase_address_heap", _rotating_phase_heap)
        cfg = ctid_waves.CtidWaveConfig(worker_count=2, wave_shards=4, min_pages=4, work_mem="64MB")
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            outcome = await ctid_waves.run_address_ctid_waves(
                conn,
                CompactAddressRelation(schema_name, "heap_v1"),
                shard_sql_builder=lambda rel, pred: (
                    f'INSERT INTO "{schema_name}".collected SELECT a.id FROM ONLY {rel} a WHERE {pred}'
                ),
                pool_factory=_pool_factory(dsn),
                config=cfg,
            )
        assert outcome.used_parallel is True
        assert len(outcome.wave_durations_s) >= 2
        assert len(pre_rotation_counts) == 1
        assert 0 < pre_rotation_counts[0] < 2000
        assert outcome.final_base == CompactAddressRelation(schema_name, "heap_v1_retained")
        assert outcome.total_rows == 2000
        distinct_ids = await conn.fetchval(f'SELECT count(DISTINCT id) FROM "{schema_name}".collected')
        assert distinct_ids == 2000
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _seed_frozen_hyperedge_schema(conn, schema_name: str, loc_a: str, loc_b: str) -> None:
    """Create a minimal committed frozen hyperedge schema for pooled-vs-direct parity checks."""
    addr_a = str(UUID(int=601))
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"""CREATE TABLE "{schema_name}".networks (network_seq integer NOT NULL, network_source_key text NOT NULL);
        INSERT INTO "{schema_name}".networks VALUES (0, 'net-a'), (1, 'net-b');
        CREATE TABLE "{schema_name}".locations (
            location_seq integer NOT NULL, location_id uuid NOT NULL,
            address_key uuid NOT NULL, canonical_identity text NOT NULL, location_resource_id text NOT NULL
        );
        INSERT INTO "{schema_name}".locations VALUES
            (0, '{loc_a}'::uuid, '{addr_a}'::uuid, 'v2|a', 'loc-a'),
            (1, '{loc_b}'::uuid, '{addr_a}'::uuid, 'v2|b', 'loc-b');
        CREATE TABLE "{schema_name}".network_sets (
            network_set_id integer NOT NULL, network_seqs integer[] NOT NULL, network_multiplicities bigint[] NOT NULL
        );
        INSERT INTO "{schema_name}".network_sets VALUES (0, ARRAY[0, 1], ARRAY[1, 2]::bigint[]);
        CREATE TABLE "{schema_name}".location_sets (
            location_set_id integer NOT NULL, location_seqs integer[] NOT NULL, location_multiplicities bigint[] NOT NULL
        );
        INSERT INTO "{schema_name}".location_sets VALUES (0, ARRAY[0, 1], ARRAY[1, 1]::bigint[]);
        CREATE TABLE "{schema_name}".roles (
            provider_id text NOT NULL, is_affiliation boolean NOT NULL, resource_id text NOT NULL,
            network_set_id integer NOT NULL, location_set_id integer NOT NULL
        );
        INSERT INTO "{schema_name}".roles VALUES
            ('1234567893', false, 'role-1', 0, 0),
            ('1245319599', true, 'aff-1', 0, 0);"""
    )


class _FrozenStageStub:
    def __init__(self, schema_name: str):
        self.schema_name = schema_name
        self.names = {
            "networks": "networks",
            "locations": "locations",
            "network_sets": "network_sets",
            "location_sets": "location_sets",
            "roles": "roles",
        }

    def relation(self, kind: str) -> str:
        return f'"{self.schema_name}".{self.names[kind]}'


async def _run_frozen_factored_mapping(conn, dsn: str, frozen_read, loc_a: str, loc_b: str, *, use_pool: bool):
    """Map one frozen hyperedge graph either via auxiliary reader pool or direct connection."""
    from types import SimpleNamespace

    from process import network_fhir_typed_hyperedge_mapping as hyperedge_map
    from process import network_fhir_typed_mapping as typed_map

    mapper_cls = typed_map._native_mapping_class("TypedHyperedgeMapper")
    interner_cls = typed_map._native_mapping_class("FactoredNetworkSetInterner")
    mapper = mapper_cls("gen-test")
    async with conn.transaction():
        await conn.execute(
            "CREATE TEMP TABLE pg_temp.t_app (source_key text, source_generation text, network_id integer) ON COMMIT DROP;"
            "INSERT INTO pg_temp.t_app VALUES ('net-a','gen-test',10), ('net-b','gen-test',20);"
            "CREATE TEMP TABLE pg_temp.t_bind (provider_system text, provider_id text, location_id uuid) ON COMMIT DROP;"
            f"INSERT INTO pg_temp.t_bind VALUES ('npi','1234567893','{loc_a}'::uuid), ('npi','1245319599','{loc_b}'::uuid);"
            "CREATE TEMP TABLE pg_temp.t_mem ("
            "provider_system text, provider_id text, location_id uuid, network_set_id integer, membership_rows bigint) ON COMMIT DROP;"
        )
        mapping_stub = SimpleNamespace(
            table_names={"memberships": "t_mem"},
            relation=lambda kind: "pg_temp.t_bind" if kind == "bindings" else "pg_temp.t_mem",
        )
        bindings_stub = typed_map._PreparedBindingRows("pg_temp.t_app", 2)
        await typed_map._load_pair_mapper_inputs(conn, mapping_stub, bindings_stub, ("gen-test",), mapper)
        if use_pool:
            async with _pool_factory(dsn)(max_workers=2) as pool:
                assert await hyperedge_map.has_streamed_frozen_graph_on_pool(pool, frozen_read, mapper) is True
        else:
            await hyperedge_map.stream_hyperedge_factored_inputs(conn, frozen_read, mapper)
        totals = await hyperedge_map.finish_factored_hyperedge_mapper(conn, mapping_stub, mapper, interner_cls())
        mem_rows = [
            tuple(rec)
            for rec in await conn.fetch(
                "SELECT provider_system, provider_id, location_id, network_set_id, membership_rows "
                "FROM pg_temp.t_mem ORDER BY provider_id, location_id"
            )
        ]
        return totals, mem_rows


@pytest.mark.asyncio
async def test_frozen_graph_pool_stream_matches_direct_factored_mapping():
    """Verify auxiliary-pool frozen graph streaming matches direct factored mapping byte-for-byte."""
    from process import network_fhir_typed_capture as typed_capture
    from process import network_fhir_typed_hyperedge_mapping as hyperedge_map
    from process import network_fhir_typed_mapping as typed_map

    if (
        typed_map._native_mapping_class("TypedHyperedgeMapper") is None
        or typed_map._native_mapping_class("FactoredNetworkSetInterner") is None
    ):
        pytest.skip("Rust extension unavailable")

    dsn = _test_dsn()
    schema_name = f"test_frozen_map_{uuid4().hex[:8]}"
    loc_a, loc_b = str(UUID(int=501)), str(UUID(int=502))
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_frozen_hyperedge_schema(conn, schema_name, loc_a, loc_b)
        frozen_read = typed_capture.TypedGraphRead(
            stage=_FrozenStageStub(schema_name),
            capture={"graph": {"counts": {}}},
            anchor=typed_capture.TypedGraphAnchor(str(uuid4()), "2026-06-15T00:00:00.000000+00:00"),
        )
        assert hyperedge_map.is_frozen_typed_capture_stage(frozen_read) is True
        direct_totals, direct_rows = await _run_frozen_factored_mapping(
            conn, dsn, frozen_read, loc_a, loc_b, use_pool=False
        )
        pooled_totals, pooled_rows = await _run_frozen_factored_mapping(
            conn, dsn, frozen_read, loc_a, loc_b, use_pool=True
        )
        assert pooled_totals == direct_totals
        assert pooled_rows == direct_rows
        assert len(pooled_rows) == 2
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def test_v7_empty_provider_only_roles_fast_skip_predicate():
    """Only verified frozen v7 captures with provider_only_roles rows == 0 may skip _map_provider_rows."""
    from process import network_fhir_typed_capture as typed_capture
    from process import network_fhir_typed_mapping as typed_map

    v7_stage = _FrozenStageStub("schema_v7")
    v7_stage.names = {**v7_stage.names, "provider_only_roles": "source_provider_only_roles"}
    anchor = typed_capture.TypedGraphAnchor(str(uuid4()), "2026-06-15T00:00:00.000000+00:00")
    v7_empty = typed_capture.TypedGraphRead(
        stage=v7_stage,
        capture={"graph": {"counts": {}}, "content": {"provider_only_roles": {"rows": 0, "sha256": "0" * 64}}},
        anchor=anchor,
    )
    v7_nonempty = typed_capture.TypedGraphRead(
        stage=v7_stage,
        capture={"graph": {"counts": {}}, "content": {"provider_only_roles": {"rows": 3, "sha256": "0" * 64}}},
        anchor=anchor,
    )
    v6_stage = typed_capture.TypedGraphRead(
        stage=_FrozenStageStub("schema_v6"),
        capture={"graph": {"counts": {}}, "content": {"cells": {"rows": 5, "sha256": "0" * 64}}},
        anchor=anchor,
    )
    v7_bool_rows = typed_capture.TypedGraphRead(
        stage=v7_stage,
        capture={"graph": {"counts": {}}, "content": {"provider_only_roles": {"rows": False, "sha256": "0" * 64}}},
        anchor=anchor,
    )
    assert typed_map._has_known_empty_provider_only_roles(v7_empty) is True
    assert typed_map._has_known_empty_provider_only_roles(v7_nonempty) is False
    assert typed_map._has_known_empty_provider_only_roles(v7_bool_rows) is False
    assert typed_map._has_known_empty_provider_only_roles(v6_stage) is False
    assert typed_map._has_known_empty_provider_only_roles(v7_stage) is False


@pytest.mark.asyncio
async def test_frozen_graph_split_local_prep_and_chunk_cancel():
    """Pool streaming prepares local sets off-connection and drains prefetched COPY chunks on error."""
    from types import SimpleNamespace

    from process import network_fhir_typed_capture as typed_capture
    from process import network_fhir_typed_hyperedge_mapping as hyperedge_map
    from process import network_fhir_typed_mapping as typed_map

    mapper_cls = typed_map._native_mapping_class("TypedHyperedgeMapper")
    interner_cls = typed_map._native_mapping_class("FactoredNetworkSetInterner")
    if mapper_cls is None or interner_cls is None or not hasattr(mapper_cls, "prepare_factored_local"):
        pytest.skip("Updated Rust extension unavailable")

    dsn = _test_dsn()
    schema_name = f"test_split_prep_{uuid4().hex[:8]}"
    loc_a, loc_b = str(UUID(int=601)), str(UUID(int=602))
    conn = await asyncpg.connect(dsn)
    try:
        await _seed_frozen_hyperedge_schema(conn, schema_name, loc_a, loc_b)
        frozen_read = typed_capture.TypedGraphRead(
            stage=_FrozenStageStub(schema_name),
            capture={"graph": {"counts": {}}},
            anchor=typed_capture.TypedGraphAnchor(str(uuid4()), "2026-06-15T00:00:00.000000+00:00"),
        )
        mapper = mapper_cls("gen-split")
        async with conn.transaction():
            await conn.execute(
                "CREATE TEMP TABLE pg_temp.t_app2 (source_key text, source_generation text, network_id integer) ON COMMIT DROP;"
                "INSERT INTO pg_temp.t_app2 VALUES ('net-a','gen-split',10), ('net-b','gen-split',20);"
                "CREATE TEMP TABLE pg_temp.t_bind2 (provider_system text, provider_id text, location_id uuid) ON COMMIT DROP;"
                f"INSERT INTO pg_temp.t_bind2 VALUES ('npi','1234567893','{loc_a}'::uuid), ('npi','1245319599','{loc_b}'::uuid);"
            )
            stub = SimpleNamespace(
                table_names={"memberships": "t_mem_unused"},
                relation=lambda kind: "pg_temp.t_bind2" if kind == "bindings" else "pg_temp.t_mem_unused",
            )
            await typed_map._load_pair_mapper_inputs(
                conn, stub, typed_map._PreparedBindingRows("pg_temp.t_app2", 2), ("gen-split",), mapper
            )
            async with _pool_factory(dsn)(max_workers=2) as pool:
                assert await hyperedge_map.has_streamed_frozen_graph_on_pool(pool, frozen_read, mapper) is True
            assert mapper.is_factored_locally_prepared() is True

            class _FailingCopyConnection:
                async def copy_to_table(self, *args, **kwargs):
                    raise RuntimeError("injected_copy_failure")

            with pytest.raises(RuntimeError, match="injected_copy_failure"):
                await hyperedge_map.finish_factored_hyperedge_mapper(
                    _FailingCopyConnection(), stub, mapper, interner_cls()
                )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


class _BlockingChunkMapper:
    """Test double that pauses the second prefetched COPY chunk on a threading.Event."""

    def __init__(self, entered, release, finished):
        self.chunk_calls = 0
        self._entered = entered
        self._release = release
        self._finished = finished

    def is_factored_locally_prepared(self) -> bool:
        return True

    def intern_prepared_factored(self, _interner) -> int:
        return 2

    def take_factored_office_copy_chunk(self, _max_bytes: int):
        self.chunk_calls += 1
        if self.chunk_calls == 1:
            return b"chunk-1"
        if self.chunk_calls == 2:
            self._entered.set()
            self._release.wait(timeout=5.0)
            self._finished.set()
            return b"chunk-2"
        return None

    def totals(self) -> dict:
        return {"mapped_pair_rows": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger_mode", ["copy_error", "task_cancel"])
async def test_finish_factored_waits_for_prefetch_chunk_thread_before_returning(trigger_mode: str):
    """finish_factored_hyperedge_mapper never exits while a prefetched chunk-encoding thread is still running."""
    import threading
    from types import SimpleNamespace

    from process import network_fhir_typed_hyperedge_mapping as hyperedge_map

    second_chunk_entered = threading.Event()
    release_second_chunk = threading.Event()
    second_chunk_finished = threading.Event()
    copy_entered = asyncio.Event()
    release_copy = asyncio.Event()

    class _ControlledCopyConnection:
        async def copy_to_table(self, *args, **kwargs):
            copy_entered.set()
            await asyncio.to_thread(second_chunk_entered.wait, 5.0)
            if trigger_mode == "copy_error":
                raise RuntimeError("boom_copy")
            await release_copy.wait()
            return "COPY 1"

    stub = SimpleNamespace(table_names={"memberships": "t_mem"}, membership_schema="pg_temp")
    mapper = _BlockingChunkMapper(second_chunk_entered, release_second_chunk, second_chunk_finished)
    finisher_task = asyncio.create_task(
        hyperedge_map.finish_factored_hyperedge_mapper(_ControlledCopyConnection(), stub, mapper, object())
    )
    await copy_entered.wait()
    assert await asyncio.to_thread(second_chunk_entered.wait, 5.0) is True
    if trigger_mode == "task_cancel":
        finisher_task.cancel()
        release_copy.set()
    await asyncio.sleep(0.05)
    assert not finisher_task.done()
    assert not second_chunk_finished.is_set()
    release_second_chunk.set()
    expected_exc = RuntimeError if trigger_mode == "copy_error" else asyncio.CancelledError
    with pytest.raises(expected_exc):
        await finisher_task
    assert second_chunk_finished.is_set()


async def _snapshot_geo_and_stats_tables(conn, schema_name: str) -> dict[str, str]:
    """Return ordered MD5 digests for network_geo_search and all five network_stats tables."""
    from process.network_stats_contract import (
        DIM_TABLE,
        SPECIALTY_TABLE,
        STATE_SPECIALTY_TABLE,
        STATE_TABLE,
        SUMMARY_TABLE,
    )

    order_by_table = {
        "network_geo_search": "location_key",
        DIM_TABLE: "specialty_id",
        SUMMARY_TABLE: "network_id",
        STATE_TABLE: "network_id, state_code",
        SPECIALTY_TABLE: "network_id, specialty_id",
        STATE_SPECIALTY_TABLE: "network_id, state_code, specialty_id",
    }
    digests_by_table: dict[str, str] = {}
    for table_name, order_cols in order_by_table.items():
        digests_by_table[table_name] = str(
            await conn.fetchval(
                f"SELECT COALESCE(md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY {order_cols})), '') "
                f'FROM "{schema_name}".{table_name} t'
            )
        )
    return digests_by_table


def _independent_overlap_inputs(fx: _WaveFixture):
    """Build copy_target, offices, slices, and candidate fixtures for _prepare_address_search tests."""
    from types import SimpleNamespace

    from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY

    copy_target = MembershipCopyTarget(str(UUID(int=1)), str(UUID(int=2)), str(UUID(int=3)), fx.cand_id, fx.cand_schema)
    offices = SimpleNamespace(
        custom=None,
        physical_base=CompactAddressRelation(fx.base_schema, "entity_address_unified"),
    )
    slices = SimpleNamespace(slice_contract_version=2)
    candidate_by_field = {"source_generations": {INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE}}
    return copy_target, offices, slices, candidate_by_field


async def _leftover_stats_stage_count(conn, schema_name: str) -> int:
    return int(
        await conn.fetchval(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            r"WHERE n.nspname = $1 AND c.relname LIKE '\_stats\_%' ESCAPE '\'",
            schema_name,
        )
    )


def _real_lock_overlap_spies(dsn: str, schema_name: str, orig_index_queue, orig_populate_stats):
    """Hold a real PostgreSQL SHARE lock on network_geo_search while stats reads it, proving true concurrency."""
    share_locked = asyncio.Event()
    stats_read_done = asyncio.Event()
    pool_metrics_by_name = {"active": 0, "peak": 0}
    base_pool_factory = _pool_factory(dsn)

    @asynccontextmanager
    async def _tracking_pool_factory(max_workers: int = 4):
        pool_metrics_by_name["active"] += 1
        pool_metrics_by_name["peak"] = max(pool_metrics_by_name["peak"], pool_metrics_by_name["active"])
        try:
            async with base_pool_factory(max_workers=max_workers) as pool:
                yield pool
        finally:
            pool_metrics_by_name["active"] -= 1

    async def _share_locked_index_queue(pool, jobs, *, worker_count):
        if any(job.name == "network_geo_search_gn" for job in jobs):
            async with pool.acquire() as holder_conn, holder_conn.transaction():
                await holder_conn.execute(f'LOCK TABLE "{schema_name}".network_geo_search IN SHARE MODE')
                share_locked.set()
                await asyncio.wait_for(stats_read_done.wait(), timeout=15.0)
        return await orig_index_queue(pool, jobs, worker_count=worker_count)

    async def _overlapped_stats_reader(connection, target, layout, *, is_overlapped=False, check_abort=None):
        if is_overlapped:
            await asyncio.wait_for(share_locked.wait(), timeout=15.0)
        result = await orig_populate_stats(
            connection, target, layout, is_overlapped=is_overlapped, check_abort=check_abort
        )
        if is_overlapped:
            stats_read_done.set()
        return result

    return (
        _tracking_pool_factory,
        _share_locked_index_queue,
        _overlapped_stats_reader,
        share_locked,
        stats_read_done,
        pool_metrics_by_name,
    )


@pytest.mark.asyncio
async def test_overlapped_stats_and_geo_indexes_true_concurrency_and_parity(monkeypatch):
    """Verify real PG SHARE-lock overlap with stats reads, single active pool, and bit-for-bit parity."""
    from process import network_compact_preparation as compact_prep
    from process import registry_network_import_progress as import_progress

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target, offices, slices, candidate_by_field = _independent_overlap_inputs(fx)

        async def _fake_artifacts(*_args, **_kwargs):
            return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

        monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _, seq_geo, seq_stats = await compact_prep._prepare_address_search(
                conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
            )
        seq_digests_by_table = await _snapshot_geo_and_stats_tables(conn, fx.cand_schema)

        (
            tracking_pool_factory,
            share_locked_index_queue,
            overlapped_stats_reader,
            share_locked,
            stats_read_done,
            pool_metrics_by_name,
        ) = _real_lock_overlap_spies(
            dsn, fx.cand_schema, geo_parallel._run_index_queue, network_stats.populate_network_stats_tables
        )
        recorded_steps: list[str] = []

        async def _record_step(label, **_kwargs):
            recorded_steps.append(label)

        monkeypatch.setattr(geo_parallel, "_run_index_queue", share_locked_index_queue)
        monkeypatch.setattr(network_stats, "populate_network_stats_tables", overlapped_stats_reader)
        monkeypatch.setattr(import_progress, "network_publication_step", _record_step)

        with phases.network_worker_pool_factory(tracking_pool_factory):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _, par_geo, par_stats = await compact_prep._prepare_address_search(
                    conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
                )
        par_digests_by_table = await _snapshot_geo_and_stats_tables(conn, fx.cand_schema)
        assert share_locked.is_set() and stats_read_done.is_set()
        assert pool_metrics_by_name["peak"] == 1
        assert recorded_steps[-1] == "Building network statistics"
        assert "Building geographic search index" in recorded_steps
        assert par_geo["sha256"] == seq_geo["sha256"] and par_stats["sha256"] == seq_stats["sha256"]
        assert par_digests_by_table == seq_digests_by_table
        assert await _leftover_stats_stage_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_overlapped_index_failure_propagates_and_cleans_committed_stage_tables(monkeypatch):
    """Verify index failure propagates cleanly after stats committed stage tables and rollback removes them."""
    from process import network_compact_preparation as compact_prep

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target, offices, slices, candidate_by_field = _independent_overlap_inputs(fx)

        async def _fake_artifacts(*_args, **_kwargs):
            return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

        stage_committed = asyncio.Event()
        observed_stage_counts: list[int] = []
        orig_index_queue = geo_parallel._run_index_queue
        orig_populate_dim = network_stats._populate_specialty_dimension

        async def _fail_index_after_stage(pool, jobs, *, worker_count):
            if any(job.name == "network_geo_search_gn" for job in jobs):
                await asyncio.wait_for(stage_committed.wait(), timeout=15.0)
                raise RuntimeError("injected_geo_index_failure")
            return await orig_index_queue(pool, jobs, worker_count=worker_count)

        async def _commit_stage_then_signal(connection, schema_name, layout):
            await orig_populate_dim(connection, schema_name, layout)
            await phases.commit_phase(connection)
            observed_stage_counts.append(await _leftover_stats_stage_count(connection, schema_name))
            stage_committed.set()

        monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
        monkeypatch.setattr(geo_parallel, "_run_index_queue", _fail_index_after_stage)
        monkeypatch.setattr(network_stats, "_select_native_stats_aggregator", lambda _conn: None)
        monkeypatch.setattr(network_stats, "_populate_specialty_dimension", _commit_stage_then_signal)
        with (
            phases.network_worker_pool_factory(_pool_factory(dsn)),
            pytest.raises(RuntimeError, match="injected_geo_index_failure"),
        ):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await compact_prep._prepare_address_search(
                    conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
                )
        assert observed_stage_counts and observed_stage_counts[0] > 0
        assert await _leftover_stats_stage_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_overlapped_stats_failure_awaits_full_index_drain_and_cleans_stages(monkeypatch):
    """Verify stats failure waits for async index cancellation unwind before pool closes and cleans stages."""
    from process import network_compact_preparation as compact_prep

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target, offices, slices, candidate_by_field = _independent_overlap_inputs(fx)

        async def _fake_artifacts(*_args, **_kwargs):
            return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

        worker_started = asyncio.Event()
        worker_drained = asyncio.Event()
        drained_flags: list[bool] = []
        observed_stage_counts: list[int] = []
        orig_populate_dim = network_stats._populate_specialty_dimension
        base_pool_factory = _pool_factory(dsn)

        @asynccontextmanager
        async def _assert_drained_pool_factory(max_workers: int = 4):
            async with base_pool_factory(max_workers=max_workers) as pool:
                try:
                    yield pool
                finally:
                    if worker_started.is_set():
                        drained_flags.append(worker_drained.is_set())

        async def _slow_unwind_queue(_pool, jobs, *, worker_count):
            if any(job.name == "network_geo_search_gn" for job in jobs):
                worker_started.set()
                try:
                    await asyncio.sleep(30.0)
                finally:
                    await asyncio.sleep(0.05)
                    worker_drained.set()

        async def _fail_stats_after_stage(connection, schema_name, layout):
            await orig_populate_dim(connection, schema_name, layout)
            await phases.commit_phase(connection)
            observed_stage_counts.append(await _leftover_stats_stage_count(connection, schema_name))
            raise ValueError("injected_stats_failure")

        monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
        monkeypatch.setattr(geo_parallel, "_run_index_queue", _slow_unwind_queue)
        monkeypatch.setattr(network_stats, "_select_native_stats_aggregator", lambda _conn: None)
        monkeypatch.setattr(network_stats, "_populate_specialty_dimension", _fail_stats_after_stage)
        with (
            phases.network_worker_pool_factory(_assert_drained_pool_factory),
            pytest.raises(ValueError, match="injected_stats_failure"),
        ):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await compact_prep._prepare_address_search(
                    conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
                )
        assert drained_flags == [True]
        assert observed_stage_counts and observed_stage_counts[0] > 0
        assert await _leftover_stats_stage_count(conn, fx.cand_schema) == 0


@pytest.mark.asyncio
async def test_overlapped_post_stats_commit_failure_drains_and_rejects_cancelled_worker(monkeypatch):
    """Verify post-stats commit failure drains workers, unrequested worker cancellation raises RuntimeError, and idle stats fails."""
    from process.network_stats_contract import NetworkStatsError

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        copy_target, _, _, _ = _independent_overlap_inputs(fx)
        layout = CompactNetworkLayout(
            CompactAddressRelation(fx.cand_schema, "network_slice_ref"),
            CompactAddressRelation(fx.base_schema, "entity_address_unified"),
            (CompactEdgeArtifact(fx.cand_id, fx.cand_schema),),
        )
        with pytest.raises(NetworkStatsError):
            await network_stats.prepare_network_stats(conn, copy_target, layout)

        worker_drained = asyncio.Event()

        async def _blocking_index_queue(_pool, _jobs, *, worker_count):
            try:
                await asyncio.sleep(30.0)
            finally:
                await asyncio.sleep(0.05)
                worker_drained.set()

        async def _failing_commit(_conn):
            raise RuntimeError("post_stats_commit_failed")

        async def _noop_coordinator(_check_abort):
            await asyncio.sleep(0)

        with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="post_stats_commit_failed"):
            patch.setattr(geo_parallel, "_run_index_queue", _blocking_index_queue)
            patch.setattr(geo_parallel, "commit_phase", _failing_commit)
            await geo_parallel._run_index_queue_with_coordinator(
                conn, None, (), worker_count=1, coordinator_work=_noop_coordinator
            )
        assert worker_drained.is_set()

        async def _self_cancelling_queue(_pool, _jobs, *, worker_count):
            raise asyncio.CancelledError()

        with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="cancelled"):
            patch.setattr(geo_parallel, "_run_index_queue", _self_cancelling_queue)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await geo_parallel._run_index_queue_with_coordinator(
                    conn, None, (), worker_count=1, coordinator_work=_noop_coordinator
                )


@pytest.mark.asyncio
async def test_overlapped_stats_respects_held_phase_without_opening_worker_pool(monkeypatch):
    """Verify held_phase skips overlap and runs sequential geo_search and stats without opening worker pools."""
    from process import network_compact_preparation as compact_prep

    dsn = _test_dsn()
    async with _wave_fixture(dsn) as (conn, fx):
        await _seed_network_stats_reference_tables(conn, fx)
        copy_target, offices, slices, candidate_by_field = _independent_overlap_inputs(fx)
        opened_pools: list[int] = []

        @asynccontextmanager
        async def _forbidden_pool_factory(max_workers: int = 4):
            opened_pools.append(max_workers)
            raise AssertionError("Worker pool must not open under held_phase")
            yield  # pragma: no cover

        async def _fake_artifacts(*_args, **_kwargs):
            return [{"candidate_id": fx.cand_id, "schema_name": fx.cand_schema}]

        monkeypatch.setattr(compact_prep, "capture_compact_edge_artifacts", _fake_artifacts)
        with phases.network_worker_pool_factory(_forbidden_pool_factory):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                with phases.held_phase(conn):
                    _, held_geo, held_stats = await compact_prep._prepare_address_search(
                        conn, copy_target, offices, slices, fx.ctrl_schema, candidate=candidate_by_field
                    )
        assert opened_pools == []
        assert held_geo is not None and held_stats is not None

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for geo-search COPY FREEZE, ordered delta carry, tuned indexes, and sharded NPI probe."""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg
import pytest

from process import network_geo_search as geo_search
from process import network_geo_search_copy_freeze as copy_freeze
from process import network_geo_search_delta as geo_delta
from process import network_geo_search_office as geo_office
from process import network_geo_search_office_parallel as office_parallel
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout

pytestmark = pytest.mark.asyncio


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn


def _pool_factory(dsn: str, *, max_cap: int = 6):
    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, min(max_workers, max_cap)))
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


async def test_partial_npi_predicate_implication_handles_varchar_casts_and_rejects_narrower():
    """Verify _is_implied_service_npi_predicate accepts varchar service_coalesced_npi and rejects narrower predicates."""
    real_pg_pred = (
        "(((type)::text = ANY ((ARRAY['primary'::character varying, 'secondary'::character varying, "
        "'practice'::character varying, 'site'::character varying])::text[])) "
        "AND (COALESCE(npi, inferred_npi) IS NOT NULL))"
    )
    permuted_pred = (
        "((COALESCE(npi, inferred_npi) IS NOT NULL) AND ((type)::text = ANY "
        "((ARRAY['site'::text, 'practice'::text, 'secondary'::text, 'primary'::text])::text[])))"
    )
    assert office_parallel._is_implied_service_npi_predicate(real_pg_pred, uses_coalesce=True) is True
    assert office_parallel._is_implied_service_npi_predicate(permuted_pred, uses_coalesce=True) is True
    assert office_parallel._is_implied_service_npi_predicate(None, uses_coalesce=True) is True
    assert office_parallel._is_implied_service_npi_predicate("(npi IS NOT NULL)", uses_coalesce=True) is False
    assert office_parallel._is_implied_service_npi_predicate("(npi IS NOT NULL)", uses_coalesce=False) is True
    assert (
        office_parallel._is_implied_service_npi_predicate("((type)::text = 'primary'::text)", uses_coalesce=True)
        is False
    )
    scored_pred = (
        "(((type)::text = ANY (ARRAY['primary'::text, 'secondary'::text, 'practice'::text, 'site'::text])) "
        "AND ((confidence_score IS NULL) OR (confidence_score >= 45)))"
    )
    assert office_parallel._is_implied_service_npi_predicate(scored_pred, uses_coalesce=True) is False


async def _seed_partial_npi_probe_fixture(conn: asyncpg.Connection, schema: str) -> tuple[str, CompactNetworkLayout]:
    """Seed base with varchar(32) type, partial service_coalesced_npi index, inferred NPI, and conflict witness."""
    await conn.execute(
        f'CREATE TABLE "{schema}".base ('
        "location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, premise_key uuid, address_key uuid, "
        "type varchar(32) NOT NULL, address_precision text, confidence_score smallint, first_line text, "
        "second_line text, pad text NOT NULL DEFAULT repeat('x', 400))"
    )
    await conn.execute(
        f'CREATE INDEX base_service_coalesced_npi ON "{schema}".base '
        "(COALESCE(npi, inferred_npi), type, address_key, location_key) "
        "WHERE type IN ('primary', 'secondary', 'practice', 'site') AND COALESCE(npi, inferred_npi) IS NOT NULL"
    )
    staged = f'"{schema}".network_geo_search_staged'
    await conn.execute(
        f"CREATE UNLOGGED TABLE {staged} ("
        "location_key text NOT NULL, npi bigint, address_key uuid, _office_premise_key uuid, "
        "lat double precision, long double precision, type text, address_precision text, "
        "max_network_score smallint, confidence_score smallint, source_count integer)"
    )
    base_records = []
    staged_records = []
    for idx in range(1, 13):
        npi = 1000000000 + idx
        premise, ak1, ak2 = uuid4(), uuid4(), uuid4()
        is_inferred = idx == 5
        row_npi, row_inf = (None, npi) if is_inferred else (npi, None)
        base_records.append(
            (f"lk-{idx}-a", row_npi, row_inf, premise, ak1, "practice", "street", 82, f"{idx} Main St", "Ste 100")
        )
        base_records.append(
            (f"lk-{idx}-b", row_npi, row_inf, premise, ak2, "practice", "street", 82, f"{idx} Main St", "Suite 100")
        )
        staged_records.append((f"lk-{idx}-a", npi, ak1, premise, 40.7, -74.0, "practice", "street", 82, 82, 2))
        staged_records.append((f"lk-{idx}-b", npi, ak2, premise, 40.7, -74.0, "practice", "street", 82, 82, 2))
        if idx == 3:
            base_records.append(
                (f"lk-{idx}-conflict", npi, None, uuid4(), ak1, "site", "street", 90, "999 Other Rd", None)
            )
    await conn.executemany(
        f'INSERT INTO "{schema}".base '
        "(location_key, npi, inferred_npi, premise_key, address_key, type, address_precision, "
        "confidence_score, first_line, second_line) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        base_records,
    )
    await conn.executemany(f"INSERT INTO {staged} VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)", staged_records)
    await conn.execute(f'VACUUM ANALYZE "{schema}".base')
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"), CompactAddressRelation(schema, "base"), ()
    )
    return staged, layout


async def _fetch_office_map_rows(conn: asyncpg.Connection, schema: str, staged: str, layout: CompactNetworkLayout):
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        map_rel = await geo_office.build_network_geo_office_map(
            conn,
            schema,
            staged,
            layout,
            loo_scores_table=None,
            loo_plan=None,
            has_carried_loo=False,
            has_staged_premise_key=True,
        )
        return [
            tuple(entry)
            for entry in await conn.fetch(
                f"SELECT npi, address_key, office_key, office_location_keys FROM {map_rel} ORDER BY npi, address_key"
            )
        ]


async def test_parallel_sharded_npi_index_probe_matches_serial_with_partial_index(monkeypatch, caplog):
    """Sharded sorted-NPI probe recognizes varchar partial service_coalesced_npi index and matches serial 0/0."""
    dsn = _test_dsn()
    schema = f"geo_npip_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged, layout = await _seed_partial_npi_probe_fixture(conn, schema)
        assert await office_parallel._has_effective_npi_btree_index(
            conn, f'"{schema}".base', frozenset({"npi", "inferred_npi"})
        )
        serial_rows = await _fetch_office_map_rows(conn, schema, staged, layout)
        assert len(serial_rows) >= 20

        monkeypatch.setattr(office_parallel, "_PARALLEL_PROBE_MIN_RAW_NPIS", 4)
        monkeypatch.setattr(office_parallel, "_PARALLEL_PROBE_SHARDS", 6)
        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn, max_cap=4)):
            parallel_rows = await _fetch_office_map_rows(conn, schema, staged, layout)
        assert parallel_rows == serial_rows
        assert any(
            "label='office_source_extract'" in msg and "parallel=1" in msg and "index_probe=1" in msg
            for msg in caplog.messages
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_copy_freeze_tables(conn: asyncpg.Connection, schema: str) -> tuple[copy_freeze.GeoCopyStreamSpec, ...]:
    await conn.execute(
        f'CREATE TABLE "{schema}".pred_geo (location_key text NOT NULL, seq_ord integer NOT NULL, '
        f"pad text NOT NULL DEFAULT repeat('p', 500))"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".pred_geo(location_key, seq_ord) '
        "SELECT 'lk-' || lpad(g::text, 5, '0'), g FROM generate_series(1, 600) g"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".target_geo (location_key text NOT NULL CHECK (length(location_key) > 0), '
        f"seq_ord integer NOT NULL, pad text NOT NULL)"
    )
    return (
        copy_freeze.GeoCopyStreamSpec(
            f'SELECT location_key, seq_ord, pad FROM ONLY "{schema}".pred_geo WHERE seq_ord <= 500',
            extra_settings=(
                ("max_parallel_workers_per_gather", "0"),
                ("synchronize_seqscans", "off"),
                ("enable_mergejoin", "off"),
            ),
        ),
        copy_freeze.GeoCopyStreamSpec(
            f'SELECT location_key, seq_ord, pad FROM ONLY "{schema}".pred_geo WHERE seq_ord > 500 ORDER BY seq_ord DESC',
            extra_settings=(("work_mem", "64MB"),),
        ),
    )


async def test_geo_copy_freeze_preserves_ctid_order_freezes_pages_and_falls_back(caplog):
    """Dual-worker COPY FREEZE preserves ctid order, sets frozen VM under an older active XID, and falls back."""
    dsn = _test_dsn()
    schema = f"geo_cf_{uuid4().hex[:10]}"
    conn, holder = await asyncpg.connect(dsn), await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        streams = await _seed_copy_freeze_tables(conn, schema)
        # Hold an older snapshot on a second connection so plain VACUUM cannot freeze non-frozen tuples.
        async with holder.transaction(isolation="repeatable_read"):
            await holder.fetchval("SELECT 1")
            caplog.clear()
            with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn, max_cap=2)):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    copied = await copy_freeze.populate_geo_target_copy_freeze(
                        conn,
                        schema,
                        "target_geo",
                        ("location_key", "seq_ord", "pad"),
                        streams,
                        input_lock_tables=(f'"{schema}".pred_geo',),
                        log_label="geo_delta_ctas",
                    )
            assert copied == 600
            assert any("label='geo_delta_ctas'" in msg and "copy_freeze=1" in msg for msg in caplog.messages)
            await conn.execute(f'VACUUM "{schema}".target_geo')
            all_visible = await conn.fetchval(
                "SELECT relallvisible FROM pg_catalog.pg_class WHERE oid = to_regclass($1)",
                f'"{schema}".target_geo',
            )
            assert int(all_visible or 0) > 0
        physical_ords = [
            int(entry["seq_ord"])
            for entry in await conn.fetch(f'SELECT seq_ord FROM ONLY "{schema}".target_geo ORDER BY ctid')
        ]
        assert physical_ords[:500] == list(range(1, 501)) and physical_ords[500:] == list(range(600, 500, -1))
        caplog.clear()
        with caplog.at_level(logging.INFO), phases.network_worker_pool_factory(_pool_factory(dsn, max_cap=1)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                fallback_rows = await copy_freeze.populate_geo_target_copy_freeze(
                    conn,
                    schema,
                    "target_geo",
                    ("location_key", "seq_ord", "pad"),
                    streams,
                    input_lock_tables=(f'"{schema}".pred_geo',),
                    log_label="geo_delta_ctas",
                )
        assert fallback_rows == 600
        assert any("label='geo_delta_ctas'" in msg and "copy_freeze=0" in msg for msg in caplog.messages)
    finally:
        await holder.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_geo_search_tuned_indexes_satisfy_built_and_profile_checks():
    """Tuned GiST/GIN/B-tree reloptions match pg_get_indexdef and pass built-index + profile verifiers."""
    dsn = _test_dsn()
    schema = f"geo_idx_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        table = f'"{schema}".{geo_search.TABLE}'
        await conn.execute(
            f"CREATE TABLE {table} ("
            "location_key varchar(64) NOT NULL, geo public.geography(Point, 4326), "
            "canonical_network_ids integer[] NOT NULL, taxonomy_array integer[], "
            "max_network_score smallint, type text, address_precision text, "
            "lat double precision, long double precision, state_name text, city_name text, "
            "npi bigint, inferred_npi bigint)"
        )
        jobs = geo_parallel.lpt_geo_index_jobs(
            table,
            table_name=geo_search.TABLE,
            predicate=geo_search._PREDICATE,
            default_min_score=geo_search.DEFAULT_MIN_ADDRESS_SCORE,
            default_score_index=geo_search._DEFAULT_SCORE_INDEX,
            taxonomy_score_index=geo_search._TAXONOMY_SCORE_INDEX,
            city_index=geo_search._CITY_INDEX,
            network_index=geo_search._NETWORK_INDEX,
        )
        for job in jobs:
            await conn.execute(job.statement)
        indexes = await geo_search._index_records(conn, table)
        geo_search._require_built_geo_indexes(indexes, schema)
        descriptor_by_field = {
            "contract": geo_search.CONTRACT,
            "scope": {"schema_name": schema},
            "indexes": [
                idx for idx in indexes if idx["name"] in (f"{geo_search.TABLE}_pkey", f"{geo_search.TABLE}_gn")
            ],
        }
        geo_search._require_index_profile(descriptor_by_field)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_delta_staging_fixture(conn: asyncpg.Connection, schema: str) -> CompactNetworkLayout:
    base_rel = CompactAddressRelation(schema, "base_addr")
    layout = CompactNetworkLayout(CompactAddressRelation(schema, "network_slice_ref"), base_rel, ())
    await conn.execute(
        f'CREATE TABLE "{schema}".base_addr ('
        "location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, address_key uuid, "
        "lat double precision, long double precision, taxonomy_array integer[], type text, "
        "address_precision text, row_origin text NOT NULL DEFAULT 'cms', state_name text, "
        "city_name text, zip5 text, postal_code text, county_fips text, "
        "procedures_array integer[], medications_array integer[], plans_network_array integer[], "
        "aca_plan_array integer[], aca_network_array integer[], ptg_plan_array integer[], "
        "ptg_source_array integer[], group_plan_array integer[], confidence_score smallint, "
        "source_count integer, premise_key uuid, address_source_mask bigint, "
        "global_logit real, building_key varchar(128), distinct_payer_count integer, "
        "payer_positive_logits jsonb)"
    )
    await conn.execute(
        f'CREATE UNLOGGED TABLE "{schema}".recompute (location_key text PRIMARY KEY, network_ids integer[] NOT NULL)'
    )
    for idx in range(1, 25):
        lk = f"lk-{idx:03d}"
        await conn.execute(
            f'INSERT INTO "{schema}".base_addr('
            "location_key, npi, address_key, lat, long, taxonomy_array, type, address_precision, "
            "state_name, city_name, zip5, postal_code, county_fips, confidence_score, source_count, "
            "premise_key, address_source_mask, global_logit, building_key, distinct_payer_count) "
            "VALUES ($1, $2, $3, 42.36, -71.05, ARRAY[11], 'practice', 'street', "
            "'MA', 'Boston', '02101', '02101', '25025', 85, 2, $4, 1, 1.5, 'bk-1', 1)",
            lk,
            1000000000 + idx,
            uuid4(),
            uuid4(),
        )
        await conn.execute(f'INSERT INTO "{schema}".recompute VALUES ($1, $2)', lk, [10, 10 + (idx % 3)])
    return layout


async def test_parallel_delta_staging_matches_serial_page_helper(monkeypatch):
    """Parallel 6-worker delta staging matches serial _page_single_artifact_relation 0/0."""
    dsn = _test_dsn()
    schema = f"geo_dstg_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        layout = await _seed_delta_staging_fixture(conn, schema)
        staged_shape, _ = geo_search._geo_projection_shape_clauses(layout)
        serial_tbl, parallel_tbl = f'"{schema}".staged_serial', f'"{schema}".staged_parallel'
        await conn.execute(f"CREATE UNLOGGED TABLE {serial_tbl} {staged_shape}")
        await conn.execute(f"CREATE UNLOGGED TABLE {parallel_tbl} {staged_shape}")
        serial_count = await geo_search._page_single_artifact_relation(
            conn, serial_tbl, f'"{schema}".recompute', layout, networks_column="network_ids"
        )
        monkeypatch.setattr(geo_delta, "_PARALLEL_DELTA_STAGE_MIN_ROWS", 4)
        monkeypatch.setattr(geo_delta, "_PARALLEL_DELTA_STAGE_SHARDS", 6)
        ctx = geo_delta._DeltaStageContext(
            schema, parallel_tbl, f'"{schema}".recompute', layout, None, serial_count, None, None, None
        )
        with phases.network_worker_pool_factory(_pool_factory(dsn, max_cap=4)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                par_count = await geo_delta._try_stage_delta_rows_parallel(conn, ctx)
        assert par_count == serial_count == 24
        query_tail = "SELECT location_key, canonical_network_ids, max_network_score FROM {} ORDER BY location_key"
        serial_rows = [tuple(entry) for entry in await conn.fetch(query_tail.format(serial_tbl))]
        parallel_rows = [tuple(entry) for entry in await conn.fetch(query_tail.format(parallel_tbl))]
        assert parallel_rows == serial_rows
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

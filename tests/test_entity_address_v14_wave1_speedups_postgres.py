# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and contract tests for V14 entity-address Wave 1 speedups."""

from __future__ import annotations

import asyncio
import importlib
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from db.models import EntityAddressEvidence, EntityAddressUnified
from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_phase as corr_phase
from process import address_corroboration_scoring as scoring
from process import entity_address_aggregation_batch as agg_batch
from process import entity_address_phone_consensus as phone_consensus
from process import provider_directory_cms_native_layout as cms_layout
from process.addresses.pipeline import enrichment_sql, raw_enrich_fast, support_sql
from process.addresses.staging import stage_indexes
from process.addresses.staging.raw_sql import prepare_raw_stage_sql
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions
from tests.test_entity_address_phone_consensus import (
    _RECONCILE_RAW_VOTER_ENTRIES,
    _RECONCILE_STAGE_SEED_ENTRIES,
)
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection

native = importlib.import_module("process.entity_address_unified")


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


async def _connect_isolated_schema(monkeypatch):
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_wave1_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    return database, schema


async def _seed_bridge_tables(database, schema: str) -> None:
    await database.status(
        f"""
        CREATE TABLE {schema}.stage_src (
            location_key varchar(64) PRIMARY KEY, entity_type varchar(64) NOT NULL,
            entity_id varchar(128) NOT NULL, npi bigint, aca_plan_array varchar[],
            plans_network_array int[], aca_network_array varchar[],
            procedures_array int[], medications_array int[]
        );
        """
    )
    await database.status(
        f"""
        INSERT INTO {schema}.stage_src VALUES
        ('k_empty', 'npi', '1001', 1001, ARRAY[]::varchar[], ARRAY[0]::int[], ARRAY[]::varchar[], ARRAY[0]::int[], ARRAY[0]::int[]),
        ('k_null',  'npi', '1002', 1002, NULL, NULL, NULL, NULL, NULL),
        ('k_blank', 'npi', '1003', 1003, ARRAY['']::varchar[], ARRAY[0, 0]::int[], ARRAY['']::varchar[], ARRAY[0, 0]::int[], ARRAY[0, 0]::int[]),
        ('k_mixed', 'npi', '1004', 1004, ARRAY['', 'P1', 'P1']::varchar[], ARRAY[0, 7, 7]::int[], ARRAY['', 'N9']::varchar[], ARRAY[0, 11, 11]::int[], ARRAY[0, 22]::int[]),
        ('k_nonpi', 'org', 'org1', NULL, ARRAY['P2']::varchar[], ARRAY[8]::int[], ARRAY[]::varchar[], ARRAY[12]::int[], ARRAY[23]::int[]);
        """
    )
    for ddl in (
        f"CREATE TABLE {schema}.plan_b (location_key varchar(64), entity_type varchar(64), entity_id varchar(128), plan_id varchar, market_type varchar)",
        f"CREATE TABLE {schema}.net_b (location_key varchar(64), entity_type varchar(64), entity_id varchar(128), network_id varchar)",
        f"CREATE TABLE {schema}.proc_b (location_key varchar(64), npi bigint, code_system varchar, code varchar)",
        f"CREATE TABLE {schema}.med_b (location_key varchar(64), npi bigint, code_system varchar, code varchar)",
    ):
        await database.status(ddl)


@pytest.mark.asyncio
async def test_support_bridge_non_empty_array_guards_sql_and_postgres_parity(monkeypatch):
    """Bridge SQL skips empty/sentinel arrays before LATERAL unnest while preserving all populated rows."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        await _seed_bridge_tables(database, schema)
        plan_sql = support_sql.plan_bridge_sql(schema, "plan_b", "stage_src")
        net_sql = support_sql.network_bridge_sql(schema, "net_b", "stage_src")
        proc_sql = support_sql.procedure_bridge_sql(schema, "proc_b", "stage_src")
        med_sql = support_sql.medication_bridge_sql(schema, "med_b", "stage_src")
        assert "COALESCE(CARDINALITY(t.aca_plan_array), 0) > 0" in plan_sql
        assert "t.procedures_array <> ARRAY[0]::int[]" in proc_sql
        assert "t.medications_array <> ARRAY[0]::int[]" in med_sql
        for stmt in (plan_sql, net_sql, proc_sql, med_sql):
            await database.status(stmt)
        assert await database.all(f"SELECT location_key, plan_id FROM {schema}.plan_b ORDER BY 1, 2") == [
            ("k_mixed", "P1"),
            ("k_nonpi", "P2"),
        ]
        assert await database.all(f"SELECT location_key, network_id FROM {schema}.net_b ORDER BY 1, 2") == [
            ("k_mixed", "7"),
            ("k_mixed", "N9"),
            ("k_nonpi", "8"),
        ]
        assert await database.all(f"SELECT location_key, code FROM {schema}.proc_b ORDER BY 1, 2") == [
            ("k_mixed", "11")
        ]
        assert await database.all(f"SELECT location_key, code FROM {schema}.med_b ORDER BY 1, 2") == [("k_mixed", "22")]
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _create_geo_and_evidence_stage_tables(database, schema: str) -> None:
    await database.status("CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public")
    await database.status("CREATE EXTENSION IF NOT EXISTS intarray WITH SCHEMA public")
    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        for model, table_name in ((EntityAddressUnified, "stage_geo"), (EntityAddressEvidence, "stage_ev")):
            await conn.run_sync(
                lambda sync_conn, m=model, name=table_name: m.__table__.to_metadata(
                    m.__table__.metadata, schema=schema, name=name
                ).create(sync_conn)
            )


@pytest.mark.asyncio
async def test_geo_taxonomy_siglen56_evidence_partial_indexes_and_cms_layout_contract(monkeypatch):
    """Compact geo_taxonomy passes search/layout validators and sparse evidence indexes stay partial."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        has_exts = await database.scalar(
            "SELECT COUNT(*) = 2 FROM pg_available_extensions WHERE name IN ('postgis', 'intarray')"
        )
        if not has_exts:
            pytest.skip("PostGIS and intarray extensions are required")
        await _create_geo_and_evidence_stage_tables(database, schema)
        geo_specs = [
            idx for idx in EntityAddressUnified.__my_additional_indexes__ if idx["name"] in {"geo_idx", "geo_taxonomy"}
        ]
        stage_geo_cls = SimpleNamespace(__tablename__="stage_geo", __main_table__=EntityAddressUnified.__main_table__)
        for _name, stmt in stage_indexes.stage_index_statements(
            stage_geo_cls, schema, geo_specs, {"complete_stage_indexes": True}
        ):
            await database.status(stmt)
        assert await database.scalar(stage_indexes.required_geo_taxonomy_index_sql(schema, "stage_geo")) is True
        idx_name = stage_indexes.stage_index_name("stage_geo", "geo_taxonomy")
        idx_def = str(await database.scalar(f"SELECT pg_get_indexdef('{schema}.{idx_name}'::regclass)"))
        assert "siglen='56'" in idx_def and "buffering=off" in idx_def and "fillfactor='100'" in idx_def

        geo_decl = next(idx for idx in geo_specs if idx["name"] == "geo_taxonomy")
        cms_layout._assert_index_keys(
            {"indkey": "0 42", "opclass_names": ["gist_geography_ops", "gist__intbig_ops"]},
            geo_decl,
            {42: "taxonomy_array"},
        )
        ev_cls = SimpleNamespace(__tablename__="stage_ev", __main_table__=EntityAddressEvidence.__main_table__)
        ev_stmts = dict(
            stage_indexes.stage_index_statements(
                ev_cls, schema, list(EntityAddressEvidence.__my_additional_indexes__), {"complete_stage_indexes": True}
            )
        )
        for sparse_col in ("plan_id", "ptg_plan_id", "ptg_source_key", "ptg_snapshot_id"):
            assert ev_stmts[sparse_col].endswith(f" WHERE {sparse_col} IS NOT NULL;")
            await database.status(ev_stmts[sparse_col])
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_stage_index_lpt_ordering_and_two_pool_scheduler(monkeypatch):
    """LPT places GiST and heavy B-trees first and bounds non-GiST concurrency without starving workers."""
    statements = stage_indexes.stage_index_statements(
        EntityAddressUnified,
        "mrf",
        list(EntityAddressUnified.__my_additional_indexes__),
        {"complete_stage_indexes": True},
    )
    ordered_names = [name for name, _stmt in statements]
    assert ordered_names[:2] == ["geo_idx", "geo_taxonomy"]
    assert ordered_names.index("service_coalesced_npi") < ordered_names.index("row_origin")

    metrics = {"active_non_gist": 0, "max_non_gist": 0, "active_gist": 0, "max_total": 0, "has_overlap": False}

    async def _fake_build(_index_name, statement, _ctx, _skipped, _progress=None):
        is_gist = " USING gist " in statement
        key = "active_gist" if is_gist else "active_non_gist"
        metrics[key] = int(metrics[key]) + 1
        metrics["max_total"] = max(
            int(metrics["max_total"]), int(metrics["active_gist"]) + int(metrics["active_non_gist"])
        )
        if not is_gist:
            metrics["max_non_gist"] = max(int(metrics["max_non_gist"]), int(metrics["active_non_gist"]))
        if int(metrics["active_gist"]) > 0 and int(metrics["active_non_gist"]) > 0:
            metrics["has_overlap"] = True
        await asyncio.sleep(0.01)
        metrics[key] = int(metrics[key]) - 1

    monkeypatch.setattr(native, "_build_stage_index", _fake_build)
    sample_stmts = [
        ("geo_taxonomy", "CREATE INDEX a ON mrf.stage USING gist (g);"),
        ("geo_idx", "CREATE INDEX b ON mrf.stage USING gist (g);"),
        *((f"bt_{i}", f"CREATE INDEX bt_{i} ON mrf.stage (c{i});") for i in range(8)),
    ]
    await stage_indexes.run_stage_index_statements(
        sample_stmts[:4], {}, index_concurrency=2, postgis_skipped_indexes=[]
    )
    assert metrics["max_total"] <= 2

    metrics.update({"active_non_gist": 0, "max_non_gist": 0, "active_gist": 0, "max_total": 0, "has_overlap": False})
    await stage_indexes.run_stage_index_statements(sample_stmts, {}, index_concurrency=12, postgis_skipped_indexes=[])
    assert metrics["has_overlap"] is True and metrics["max_non_gist"] == 5 and metrics["max_total"] <= 7

    metrics.update({"active_non_gist": 0, "max_non_gist": 0, "active_gist": 0, "max_total": 0})
    ev_stmts = [(f"ev_{i}", f"CREATE INDEX ev_{i} ON mrf.entity_address_evidence_2026 (c{i});") for i in range(6)]
    await stage_indexes.run_stage_index_statements(ev_stmts, {}, index_concurrency=12, postgis_skipped_indexes=[])
    assert metrics["max_non_gist"] == 3


async def _seed_alias_fixture(raw_conn, schema: str) -> None:
    await _install_v9_canon_functions(raw_conn, schema)
    await raw_conn.execute(
        f"""
        CREATE TABLE {schema}.stage_aliases (
            entity_type text, npi bigint, inferred_npi bigint, address_key uuid, premise_key uuid,
            address_precision text, type text, first_line text, second_line text,
            zip5 text, postal_code text, is_telehealth_only boolean DEFAULT false
        );
        CREATE TABLE {schema}.address_archive_v2 (
            address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid
        );
        CREATE TABLE {schema}.affected_npis (entity_npi bigint);
        """
    )
    ak1 = "00000000-0000-4000-8000-000000000001"
    ak2 = "00000000-0000-4000-8000-000000000002"
    ak3 = "00000000-0000-4000-8000-000000000003"
    pk1 = "00000000-0000-4000-9000-000000000001"
    pk2 = "00000000-0000-4000-9000-000000000002"
    await raw_conn.execute(
        f"""
        INSERT INTO {schema}.address_archive_v2 VALUES ('{ak1}', '{pk1}', NULL), ('{ak2}', '{pk2}', NULL), ('{ak3}', '{pk1}', NULL);
        INSERT INTO {schema}.stage_aliases VALUES
        ('npi', 1001, NULL, '{ak1}', '{pk1}', 'street', 'primary',  '100 MAIN ST',      NULL, '78701', '78701', false),
        ('npi', 1001, NULL, '{ak1}', '{pk1}', 'street', 'practice', '100 BROADWAY AVE', NULL, '78701', '78701', false),
        ('npi', 1002, NULL, '{ak2}', '{pk2}', 'street', 'primary',  '200 OAK AVE',      NULL, '78702', '78702', false),
        ('npi', 1002, NULL, '{ak2}', '{pk2}', 'street', 'practice', '200 PINE RD',      NULL, '78702', '78702', true),
        ('npi', 1003, NULL, '{ak3}', '{pk1}', 'street', 'primary',  'PO BOX 10',        NULL, '78703', '78703', false),
        ('npi', 1003, NULL, '{ak3}', '{pk1}', 'street', 'practice', 'P O BOX 10',       NULL, '78703', '78703', false),
        ('npi', 1004, NULL, '{ak2}', '{pk2}', 'street', 'primary',  '400 ELM ST',       NULL, '78704', '78704', false);
        INSERT INTO {schema}.affected_npis VALUES (1001), (1002);
        """
    )


async def _assert_alias_export_parity(raw_conn, schema: str, tmp_path: Path, affected_tbl: str | None) -> None:
    alias_cfg = office_aliases.AliasSqlConfig(
        archive_table="address_archive_v2",
        affected_group_table=affected_tbl,
        has_stage_second_line=True,
        has_stage_telehealth_only=True,
    )
    baseline_sql = scoring.score_aliases_sql(schema, "stage_aliases", config=alias_cfg)
    baseline_rows = sorted(
        (int(rec["npi"]), str(rec["legacy_key"]), str(rec["building_key"]))
        for rec in await raw_conn.fetch(baseline_sql)
    )
    assert len(baseline_rows) == 1 and baseline_rows[0][0] == 1001
    out_path = tmp_path / f"aliases_{affected_tbl or 'full'}.tsv"
    scope = scoring._affected_npi_join_sql(schema, affected_tbl, "affected", "COALESCE(t.npi,t.inferred_npi)")
    job = parallel_io._ExportJob(
        "aliases",
        out_path,
        baseline_sql,
        parallel_workers=4,
        alias_prefilter=parallel_io._AliasPrefilterPlan(schema, "stage_aliases", alias_cfg, scope),
    )
    async with raw_conn.transaction(isolation="repeatable_read"):
        stream_name, copied = await parallel_io._run_prefiltered_alias_export(raw_conn, job)
    assert stream_name == "aliases" and copied == len(baseline_rows)
    fast_rows = sorted(
        (int(parts[0]), parts[1], parts[2])
        for line in out_path.read_text(encoding="utf-8").splitlines()
        if (parts := line.split("\t"))
    )
    assert fast_rows == baseline_rows


@pytest.mark.asyncio
async def test_alias_two_phase_prefilter_exact_postgres_parity(monkeypatch, tmp_path: Path):
    """Two-phase parallel alias prefilter matches single-query select_aliases across all edge cases."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        async with database.acquire_driver() as raw_conn:
            await _seed_alias_fixture(raw_conn, schema)
            for affected_tbl in (None, "affected_npis"):
                await _assert_alias_export_parity(raw_conn, schema, tmp_path, affected_tbl)
            await raw_conn.execute(f"DELETE FROM {schema}.stage_aliases WHERE npi = 1001")
            empty_out = tmp_path / "aliases_empty.tsv"
            empty_cfg = office_aliases.AliasSqlConfig(
                archive_table="address_archive_v2", has_stage_second_line=True, has_stage_telehealth_only=True
            )
            empty_job = parallel_io._ExportJob(
                "aliases",
                empty_out,
                scoring.score_aliases_sql(schema, "stage_aliases", config=empty_cfg),
                parallel_workers=4,
                alias_prefilter=parallel_io._AliasPrefilterPlan(schema, "stage_aliases", empty_cfg, ""),
            )
            async with raw_conn.transaction(isolation="repeatable_read"):
                stream_name, copied = await parallel_io._run_prefiltered_alias_export(raw_conn, empty_job)
            assert (stream_name, copied) == ("aliases", 0) and empty_out.read_text(encoding="utf-8") == ""
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_virtual_score_tables(database, schema: str, tmp_path: Path) -> Path:
    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        for tbl in ("stage_baseline", "stage_compact"):
            await conn.run_sync(
                lambda sync_conn, name=tbl: EntityAddressUnified.__table__.to_metadata(
                    EntityAddressUnified.__table__.metadata, schema=schema, name=name
                ).create(sync_conn)
            )
    for tbl in ("stage_baseline", "stage_compact"):
        await database.status(f"ALTER TABLE {schema}.{tbl} ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")
        await database.status(
            f"""
            INSERT INTO {schema}.{tbl} (
                location_key, entity_type, entity_id, npi, type, checksum, is_telehealth_only
            ) VALUES
            ('loc_phys',     'npi', '1001', 1001, 'practice', 1, false),
            ('loc_virt_npi', 'npi', '1002', 1002, 'practice', 2, true),
            ('loc_virt_org', 'org', 'org1', NULL, 'practice', 3, true);
            """
        )
    await database.status(f"ALTER TABLE {schema}.stage_compact SET UNLOGGED")
    score_file = tmp_path / "scores.tsv"
    score_file.write_text(
        "\n".join(
            (
                'loc_phys\tbldg_1\t3\t2\t1\t1.50\t0.50\tf\t2\t1.25\t88\t3\t{"p1":0.5}',
                'loc_virt_npi\tbldg_2\t2\t2\t0\t1.00\t0.00\tf\t1\t0.75\t75\t2\t{"p1":0.4}',
            )
        )
        + "\n",
        encoding="utf-8",
    )
    return score_file


async def _assert_phase_virtual_only_skip(monkeypatch, req, avail) -> None:
    enforce_spy = AsyncMock()
    monkeypatch.setattr(corr_phase, "_enforce_virtual_only_stage_scores", enforce_spy)
    monkeypatch.setattr(corr_phase, "_resolve_corroboration_availability", AsyncMock(return_value=avail))
    monkeypatch.setattr(corr_phase, "_validate_phase_read_privileges", lambda *_a: None)
    monkeypatch.setattr(corr_phase, "_resolve_rust_binary", lambda *_a: Path("/synthetic/bin"))
    monkeypatch.setattr(corr_phase, "_load_phase_snapshots", AsyncMock(return_value=(None, None)))
    callbacks: Any = SimpleNamespace(
        has_table_column=AsyncMock(return_value=True),
        env_int=lambda _name, default, **_kw: default,
        is_env_enabled=lambda _name, default: default,
        default_evidence_shards=4,
        default_evidence_concurrency=2,
    )
    monkeypatch.setattr(
        corr_phase, "_run_rust_corroboration", AsyncMock(return_value={"virtual_only_scores_enforced": True})
    )
    await corr_phase.run_payer_corroboration_phase(req, callbacks)
    enforce_spy.assert_not_awaited()
    monkeypatch.setattr(corr_phase, "_run_rust_corroboration", AsyncMock(return_value={}))
    await corr_phase.run_payer_corroboration_phase(req, callbacks)
    enforce_spy.assert_awaited_once()


def _make_virtual_only_availability() -> corr_phase._CorroborationAvailability:
    return corr_phase._CorroborationAvailability(
        has_overlay=False,
        has_source=False,
        has_dataset=False,
        has_archive=False,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        overlay_physical="provider_directory_address_overlay",
        archive_physical="address_archive_v2",
        has_overlay_premise=False,
        has_overlay_published_at=False,
        has_dataset_acquisition_root=False,
        has_eligible_col=False,
        source_stats_exists=False,
        has_source_stats_table=False,
        has_source_stats_v8_cols=False,
        has_source_stats_version_col=False,
        has_source_stats_pq_cols=False,
        has_global_logit_col=True,
        has_building_key_col=True,
        has_entity_subtype_col=True,
        has_stage_second_line_col=True,
        has_overlay_second_line_col=False,
        has_mrf_second_line_col=False,
        has_hospital_second_line_col=False,
        has_npi_registry_dates=False,
        has_addr_canon_function=True,
        has_stage_telehealth_only_col=True,
        has_payer_logits_col=True,
    )


@pytest.mark.asyncio
async def test_compact_score_apply_folds_virtual_only_and_skips_redundant_update(monkeypatch, tmp_path: Path):
    """Fresh compact score rewrite zeroes virtual-only rows identically and lets phase skip trailing UPDATE."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(parallel_io, "_DEFAULT_MAX_APPLY_WORKERS", 4)
    try:
        score_file = await _seed_virtual_score_tables(database, schema, tmp_path)
        base_outcome = await parallel_io.apply_scores_to_stage_fast(
            database, schema, "stage_baseline", (score_file,), expected_rows=2, is_fresh_stage=False
        )
        assert base_outcome.virtual_only_scores_enforced is False
        req = corr_phase.PayerCorroborationRequest(
            db_schema=schema,
            stage_table="stage_baseline",
            available_by_name={},
            affected_group_table=None,
            context_by_key={},
            run_id=None,
        )
        avail = _make_virtual_only_availability()
        await corr_phase._enforce_virtual_only_stage_scores(req, avail)

        compact_outcome = await parallel_io.apply_scores_to_stage_fast(
            database,
            schema,
            "stage_compact",
            (score_file,),
            expected_rows=2,
            is_fresh_stage=True,
            enforce_virtual_only=True,
        )
        assert compact_outcome.virtual_only_scores_enforced is True
        rows_base = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_baseline t"
        )
        rows_compact = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_compact t"
        )
        assert rows_compact == rows_base
        await _assert_phase_virtual_only_skip(monkeypatch, req, avail)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_raw_enrichment_tables(database, schema: str) -> None:
    await database.status(
        f"CREATE TABLE {schema}.address_alias_state_v1 (singleton boolean PRIMARY KEY, generation bigint NOT NULL)"
    )
    await database.status(f"INSERT INTO {schema}.address_alias_state_v1 VALUES (true, 7)")
    for tbl in ("raw_update", "raw_append"):
        await database.status(prepare_raw_stage_sql(schema, tbl, unlogged=True))
        await database.status(
            f"""
            INSERT INTO {schema}.{tbl} (
                entity_type, entity_id, npi, type, taxonomy_array, plans_network_array,
                procedures_array, medications_array, first_line, city_name, state_name,
                postal_code, country_code, lat, long, place_id, source_priority,
                address_source, source_record_id, address_key, ptg_source_array, checksum
            )
            SELECT
                'npi', (1000 + i)::text, 1000 + i,
                CASE WHEN i % 3 = 0 THEN 'primary' ELSE 'practice' END,
                ARRAY[1]::int[], ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[],
                repeat('100 MAIN ST ', 80) || i, 'Austin', 'tx', '78701-1234', 'US',
                30.26, -97.74, 'place_' || i, 1,
                CASE WHEN i % 5 = 0 THEN 'ptg' WHEN i % 2 = 0 THEN 'nppes' ELSE 'provider_directory_fhir' END,
                'rec:' || i,
                CASE WHEN i % 4 = 0 THEN NULL ELSE ('00000000-0000-4000-8000-' || lpad(i::text, 12, '0'))::uuid END,
                ARRAY[]::varchar[],
                i
              FROM generate_series(1, 50) AS i;
            """
        )


@pytest.mark.asyncio
async def test_append_only_ctid_raw_enrichment_exact_postgres_parity(monkeypatch):
    """CTID-sharded append-only raw enrichment matches legacy UPDATE bit-for-bit across all columns."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(raw_enrich_fast, "_DEFAULT_RAW_ENRICH_MIN_PAGES", 1)
    try:
        await _seed_raw_enrichment_tables(database, schema)
        await database.status(
            enrichment_sql.enrich_raw_stage_sql(
                schema, "raw_update", archive_available=False, is_address_canon_available=False, evidence_shards=4
            )
        )
        state: Any = SimpleNamespace(
            db_schema=schema,
            context={},
            run_id=None,
            is_address_canon_available=False,
            available_relation_map={"address_archive_v2": False},
            is_bounded_run=False,
            should_reuse_raw_stage=False,
        )
        has_enriched = await raw_enrich_fast.has_enriched_raw_stage_append_only(
            state,
            "raw_append",
            enrich_shards=4,
            enrich_concurrency=4,
            has_evidence_alias_match=False,
            evidence_shards=4,
        )
        assert has_enriched is True and state.context["raw_checksum_index_skipped"] is True
        assert await native._stage_table_persistence(schema, "raw_append") == "u"
        rows_update = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY checksum) FROM {schema}.raw_update t"
        )
        rows_append = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY checksum) FROM {schema}.raw_append t"
        )
        assert rows_append == rows_update
        leftover = await database.scalar(
            "SELECT COUNT(*) FROM pg_tables WHERE schemaname = :schema AND tablename LIKE 'raw_enr_%'",
            schema=schema,
        )
        assert leftover == 0
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_archive_enrichment_fixture(database, schema: str) -> None:
    await _seed_raw_enrichment_tables(database, schema)
    ak_hit = "00000000-0000-4000-8000-000000000001"
    ak_src = "00000000-0000-4000-8000-000000000002"
    ak_tgt = "00000000-0000-4000-8000-000000000099"
    pk1 = "00000000-0000-4000-9000-000000000001"
    for ddl in (
        f"""
        CREATE FUNCTION {schema}.addr_identity_key_v1(
            text, text, text, text, text, text
        ) RETURNS text LANGUAGE sql IMMUTABLE AS $$
            SELECT COALESCE($1, '') || '|' || COALESCE($5, '')
        $$
        """,
        f"""
        CREATE FUNCTION {schema}.addr_key_v1(
            text, text, text, text, text, text
        ) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
            SELECT NULL::uuid
        $$
        """,
        f"""
        CREATE TABLE {schema}.address_archive_v2 (
            address_key uuid PRIMARY KEY, identity_key text, premise_key uuid,
            identity_version integer DEFAULT 2, precision varchar DEFAULT 'street',
            zip5 varchar, state_code varchar, city_norm varchar,
            lat numeric, long numeric, place_id varchar, merged_into uuid
        )
        """,
        f"""
        CREATE TABLE {schema}.address_alias_v1 (
            source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL,
            source_identity_key text, target_identity_key text,
            alias_kind varchar NOT NULL, revoked_at timestamp
        )
        """,
    ):
        await database.status(ddl)
    id1 = "100 MAIN ST " * 80 + "1|78701-1234"
    id2 = "100 MAIN ST " * 80 + "2|78701-1234"
    await database.status(
        f"""
        INSERT INTO {schema}.address_archive_v2 VALUES
        ('{ak_hit}', :id1, '{pk1}', 2, 'street', '78701', 'TX', 'AUSTIN', 30.27, -97.75, 'arch_p1', NULL),
        ('{ak_tgt}', 'tgt_id', '{pk1}', 2, 'street', '78701', 'TX', 'AUSTIN', 30.28, -97.76, 'arch_p2', NULL)
        """,
        id1=id1,
    )
    await database.status(
        f"""
        INSERT INTO {schema}.address_alias_v1 VALUES
        ('{ak_src}', '{ak_tgt}', :id2, 'tgt_id', 'numeric_grid_direction_v1', NULL)
        """,
        id2=id2,
    )


@pytest.mark.asyncio
async def test_append_only_ctid_raw_enrichment_with_archive_and_alias_generation_parity(monkeypatch):
    """Archive-joined and alias-stamped append-only enrichment matches UPDATE bit-for-bit."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(raw_enrich_fast, "_DEFAULT_RAW_ENRICH_MIN_PAGES", 1)
    try:
        await _seed_archive_enrichment_fixture(database, schema)
        await database.status(
            enrichment_sql.enrich_raw_stage_sql(
                schema,
                "raw_update",
                archive_available=True,
                is_address_canon_available=True,
                has_evidence_alias_match=False,
                evidence_shards=4,
            )
        )
        state: Any = SimpleNamespace(
            db_schema=schema,
            context={},
            run_id=None,
            is_address_canon_available=True,
            available_relation_map={"address_archive_v2": True},
            is_bounded_run=False,
            should_reuse_raw_stage=False,
        )
        has_enriched = await raw_enrich_fast.has_enriched_raw_stage_append_only(
            state,
            "raw_append",
            enrich_shards=4,
            enrich_concurrency=4,
            has_evidence_alias_match=False,
            evidence_shards=4,
        )
        assert has_enriched is True
        rows_update = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY checksum) FROM {schema}.raw_update t"
        )
        rows_append = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY checksum) FROM {schema}.raw_append t"
        )
        assert rows_append == rows_update
        assert any(row["address_is_aliased"] is True for row in rows_append)
        assert all(str(row["base_address_version"]).endswith("+alias-v1:g7") for row in rows_append)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_reconcile_tables(database, schema: str) -> None:
    stage_ddl = """
        location_key varchar(64) PRIMARY KEY, entity_type varchar(64) NOT NULL, entity_id varchar(128) NOT NULL,
        npi bigint, inferred_npi bigint, type varchar(32) NOT NULL, row_origin varchar(32) DEFAULT 'base',
        address_key uuid, country_code varchar(8) DEFAULT 'US',
        telephone_number varchar, phone_number varchar(15), phone_extension varchar(16),
        fax_number varchar, fax_number_digits varchar(15), fax_extension varchar(16),
        lat numeric, long numeric, source_mask bigint DEFAULT 0, source_count int DEFAULT 1,
        distinct_payer_count int DEFAULT 0, address_sources varchar[] DEFAULT ARRAY[]::varchar[],
        updated_at timestamp DEFAULT '2026-12-01 00:00:00'
    """
    raw_ddl = """
        location_key varchar(64) NOT NULL, address_source varchar NOT NULL,
        source_record_id varchar NOT NULL, phone_number varchar(15)
    """
    for ddl in (
        f"CREATE TABLE {schema}.stage_base ({stage_ddl})",
        f"CREATE TABLE {schema}.stage_fast ({stage_ddl})",
        f"CREATE TABLE {schema}.raw_voters ({raw_ddl})",
        f"CREATE INDEX raw_voters_loc_idx ON {schema}.raw_voters (location_key)",
    ):
        await database.status(ddl)
    async with database.acquire_driver() as raw_conn:
        for tbl in ("stage_base", "stage_fast"):
            await raw_conn.executemany(
                f"""
                INSERT INTO {schema}.{tbl} (
                    location_key, entity_type, entity_id, npi, type, address_key,
                    telephone_number, phone_number, phone_extension,
                    fax_number, fax_number_digits, fax_extension,
                    source_mask, source_count, distinct_payer_count, address_sources
                ) VALUES ($1,$2,$3,$4,$5,$6::uuid,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
                """,
                _RECONCILE_STAGE_SEED_ENTRIES,
            )
        await raw_conn.executemany(
            f"INSERT INTO {schema}.raw_voters VALUES ($1,$2,$3,$4)", _RECONCILE_RAW_VOTER_ENTRIES
        )


@pytest.mark.asyncio
async def test_cross_role_phone_reconcile_two_step_fast_path_exact_postgres_parity(monkeypatch):
    """Two-step temp-table cross-role phone reconcile matches single-statement SQL and handles shortcuts."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        await _seed_reconcile_tables(database, schema)
        baseline_count = int(
            await database.status(
                phone_consensus.cross_role_phone_reconciliation_sql(schema, "stage_base", raw_table="raw_voters")
            )
            or 0
        )
        ctx: dict = {}
        fast_count = await phone_consensus.reconcile_stage_cross_role_phones(
            native, schema, "stage_fast", raw_table="raw_voters", context=ctx
        )
        assert fast_count == baseline_count and fast_count > 0
        rows_base = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_base t"
        )
        rows_fast = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_fast t"
        )
        assert rows_fast == rows_base
        assert (
            await phone_consensus.reconcile_stage_cross_role_phones(
                native, schema, "stage_fast", raw_table="raw_voters", context=ctx
            )
            == 0
        )
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


def test_ordinary_aggregate_work_mem_scaling_bounds(monkeypatch):
    """Ordinary aggregate work_mem scales safely within 8 GB budget and respects overrides and admission."""
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", raising=False)
    fake_db = SimpleNamespace(_transaction_binding=lambda: None)
    fake_sql = SimpleNamespace(
        db=fake_db,
        DEFAULT_SQL_WORK_MEM="256MB",
        _env_sql_setting=native._env_sql_setting,
        _entity_address_sql_settings=lambda: [("work_mem", "256MB")],
    )
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 4) == "1024MB"
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 12) == "682MB"
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 16) == "512MB"
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 64) is None

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", "256MB")
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 4) is None
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", raising=False)

    custom_sql = SimpleNamespace(
        db=fake_db,
        DEFAULT_SQL_WORK_MEM="256MB",
        _env_sql_setting=native._env_sql_setting,
        _entity_address_sql_settings=lambda: [("work_mem", "384MB")],
    )
    assert agg_batch._ordinary_aggregate_work_mem(custom_sql, 4) is None
    bound_sql = SimpleNamespace(
        db=SimpleNamespace(_transaction_binding=lambda: object()),
        DEFAULT_SQL_WORK_MEM="256MB",
        _env_sql_setting=native._env_sql_setting,
        _entity_address_sql_settings=lambda: [("work_mem", "256MB")],
    )
    assert agg_batch._ordinary_aggregate_work_mem(bound_sql, 4) is None
    monkeypatch.setattr(agg_batch.batch, "_is_admitted_scope", lambda: True)
    assert agg_batch._ordinary_aggregate_work_mem(fake_sql, 4) is None


def _make_cancelling_acquire(orig_acquire):
    calls: list[int] = []

    class _CancellingCreateCtx:
        async def __aenter__(self):
            self._ctx = orig_acquire()
            return await self._ctx.__aenter__()

        async def __aexit__(self, exc_type, exc, tb):
            await self._ctx.__aexit__(exc_type, exc, tb)
            if exc_type is None:
                raise asyncio.CancelledError

    def _intercept():
        if not calls:
            calls.append(1)
            return _CancellingCreateCtx()
        return orig_acquire()

    return _intercept


@pytest.mark.asyncio
async def test_raw_enrich_append_only_drops_scratch_when_cancelled_during_create(monkeypatch):
    """Cancellation before CREATE UNLOGGED TABLE exits still cleans up the random raw_enr_* table."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(raw_enrich_fast, "_DEFAULT_RAW_ENRICH_MIN_PAGES", 1)
    try:
        await database.status(prepare_raw_stage_sql(schema, "raw_cancel", unlogged=True))
        await database.status(
            f"INSERT INTO {schema}.raw_cancel (entity_type, entity_id, npi, type, taxonomy_array, "
            "plans_network_array, procedures_array, medications_array, first_line, source_priority, "
            "address_source, source_record_id, checksum) VALUES ('npi', '1', 1, 'primary', ARRAY[1]::int[], "
            "ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[], '1 MAIN ST', 1, 'nppes', 'r1', 1)"
        )
        orig_resolve = raw_enrich_fast._resolve_raw_enrich_setup

        async def _patched_resolve(run_state, raw_tbl, conc):
            resolved = await orig_resolve(run_state, raw_tbl, conc)
            monkeypatch.setattr(database, "acquire_driver", _make_cancelling_acquire(database.acquire_driver))
            return resolved

        monkeypatch.setattr(raw_enrich_fast, "_resolve_raw_enrich_setup", _patched_resolve)
        state: Any = SimpleNamespace(
            db_schema=schema,
            context={},
            run_id=None,
            is_address_canon_available=True,
            available_relation_map={"address_archive_v2": False},
            is_bounded_run=False,
            should_reuse_raw_stage=False,
        )
        with pytest.raises(asyncio.CancelledError):
            await raw_enrich_fast.has_enriched_raw_stage_append_only(
                state,
                "raw_cancel",
                enrich_shards=2,
                enrich_concurrency=2,
                has_evidence_alias_match=False,
                evidence_shards=2,
            )
        leftover = await database.scalar(
            f"SELECT COUNT(*) FROM pg_tables WHERE schemaname = '{schema}' AND tablename LIKE 'raw_enr_%'"
        )
        assert leftover == 0
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()

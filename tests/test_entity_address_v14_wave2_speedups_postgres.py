# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL and PostGIS parity tests for V14 entity-address Wave 2 speedups."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from db.models import EntityAddressEvidence, EntityAddressUnified
from process import address_corroboration_deferred_apply as deferred_apply
from process import address_corroboration_parallel_io as parallel_io
from process import entity_address_batch as address_batches
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_post_stage_fast as post_stage_fast
from process.addresses.pipeline import evidence_fast, support_sql, support_stage
from process.addresses.staging.raw_sql import prepare_raw_stage_sql
from process.ext import address_batch, address_batch_copy, address_batch_stage
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn

native = importlib.import_module("process.entity_address_unified")


def _pg_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Set NETWORK_REGISTRY_TEST_DSN to run PostgreSQL Wave 2 parity tests")
    return dsn


async def _connect_isolated_schema(monkeypatch) -> tuple[Any, str]:
    database = database_for_dsn(_pg_dsn())
    await database.connect()
    schema = f"w2_test_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    monkeypatch.setattr(post_stage_fast, "_has_monkeypatched_db_methods", lambda _db: False)
    return database, schema


async def _has_streaming_disabled(*_args: Any, **_kwargs: Any) -> bool:
    return False


async def _read_stage_json(database: Any, relation_name: str) -> Any:
    return await database.scalar(
        f"SELECT jsonb_agg(jsonb_build_object("
        f"'f1', first_line, 'f2', second_line, 'c', city_name, 's', state_name, "
        f"'p', postal_code, 'co', country_code, 'k', lookup_key, 'nf', native_fields"
        f") ORDER BY lookup_key) FROM {relation_name}"
    )


@pytest.mark.asyncio
async def test_streaming_address_batch_stage_matches_legacy_update_path(monkeypatch):
    """Append-only streaming COPY address batch stage matches legacy UPDATE path across edge characters."""
    if not address_batch.is_native_available():
        pytest.skip("Native address batch extension is unavailable")
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        await database.status(
            f"CREATE TABLE {schema}.inputs ("
            "first_line text, second_line text, city_name text, state_name text, postal_code text, country_code text)"
        )
        await database.status(
            f"""
            INSERT INTO {schema}.inputs VALUES
            ('100 Main St', NULL, 'Austin', 'TX', '78701', 'US'),
            ('100 Main St', '', 'Austin', 'TX', '78701', 'US'),
            ('200 Oak\\Ave\tSte 1', E'Line\\nTwo\\rEnd', 'Dallas', 'TX', '75201', 'US'),
            ('Caf\u00e9 Blvd', 'Unit 2', 'Miami', 'FL', '33101', 'US'),
            (NULL, NULL, NULL, NULL, NULL, NULL)
            """
        )
        source_sql = f"SELECT * FROM {schema}.inputs"
        tbl_stream, tbl_legacy = f'"{schema}"."batch_stream"', f'"{schema}"."batch_legacy"'
        async with database.transaction():
            await database.status(address_batch_stage.stage_ddl_sql(tbl_stream, temporary=False))
            await address_batch_stage.populate_existing_stage(database, tbl_stream, source_sql, {}, None)
        monkeypatch.setattr(address_batch_copy, "has_populated_stage_streaming", _has_streaming_disabled)
        async with database.transaction():
            await database.status(address_batch_stage.stage_ddl_sql(tbl_legacy, temporary=False))
            await address_batch_stage.populate_existing_stage(database, tbl_legacy, source_sql, {}, None)
        stream_rows = await _read_stage_json(database, tbl_stream)
        legacy_rows = await _read_stage_json(database, tbl_legacy)
        assert stream_rows == legacy_rows and len(stream_rows) == 5
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _create_alias_support_tables(database: Any, schema: str) -> None:
    """Create stub canonical functions, archive, alias, and batch cache tables."""
    await database.status(prepare_raw_stage_sql(schema, "raw_alias", unlogged=True))
    await database.status(
        f"CREATE FUNCTION {schema}.addr_key_v1(text, text, text, text, text, text) "
        "RETURNS uuid LANGUAGE sql IMMUTABLE AS $$ SELECT NULL::uuid $$;"
    )
    await database.status(
        f"CREATE FUNCTION {schema}.addr_identity_key_v1(text, text, text, text, text, text) "
        "RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT COALESCE($1, '') || '|' || COALESCE($5, '') $$;"
    )
    await database.status(
        f"CREATE TABLE {schema}.address_archive_v2 (address_key uuid PRIMARY KEY, identity_key text, merged_into uuid);"
    )
    await database.status(
        f"CREATE TABLE {schema}.address_alias_v1 ("
        "source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL, "
        "source_identity_key text, target_identity_key text, revoked_at timestamp);"
    )
    await database.status(
        f"""
        CREATE UNLOGGED TABLE {schema}.batch_cache (
            row_id bigint NOT NULL,
            first_line text COLLATE "C", second_line text COLLATE "C",
            city_name text COLLATE "C", state_name text COLLATE "C",
            postal_code text COLLATE "C", country_code text COLLATE "C",
            lookup_key text COLLATE "C" NOT NULL, native_fields jsonb
        );
        """
    )


async def _seed_alias_integrity_fixture(database: Any, schema: str) -> tuple[str, str]:
    """Seed one active alias, one clean target archive row, and 30 raw rows with batch cache."""
    ak_src = "00000000-0000-4000-8000-000000000010"
    ak_tgt = "00000000-0000-4000-8000-000000000020"
    ak_other = "00000000-0000-4000-8000-000000000030"
    await _create_alias_support_tables(database, schema)
    await database.status(
        f"""
        INSERT INTO {schema}.raw_alias (
            entity_type, entity_id, npi, type, taxonomy_array, plans_network_array,
            procedures_array, medications_array, first_line, city_name, state_name,
            postal_code, country_code, source_priority, address_source, source_record_id,
            address_key, checksum
        )
        SELECT 'npi', (1000 + i)::text, 1000 + i, 'primary',
               ARRAY[1]::int[], ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[],
               CASE WHEN i = 1 THEN '100 ALIAS ST' ELSE repeat('200 OK ST ', 40) || i END,
               'Austin', 'TX', '78701', 'US', 1, 'nppes', 'r:' || i,
               CASE WHEN i = 1 THEN '{ak_other}'::uuid ELSE '{ak_tgt}'::uuid END, i
          FROM generate_series(1, 30) AS i;
        """
    )
    await database.status(
        f"""
        INSERT INTO {schema}.batch_cache
        SELECT DISTINCT ON (first_line)
            row_number() OVER (), first_line, second_line, city_name, state_name, postal_code, country_code,
            jsonb_build_array(first_line, second_line, city_name, state_name, postal_code, country_code)::text,
            CASE WHEN first_line = '100 ALIAS ST'
                 THEN jsonb_build_object('address_key', '{ak_src}', 'identity_key', '100 ALIAS ST|78701')
                 ELSE jsonb_build_object('address_key', '{ak_tgt}', 'identity_key', first_line || '|78701') END
          FROM {schema}.raw_alias;
        """
    )
    await database.status(f"INSERT INTO {schema}.address_archive_v2 VALUES ('{ak_tgt}', 'tgt_id', NULL);")
    await database.status(
        f"INSERT INTO {schema}.address_alias_v1 VALUES ('{ak_src}', '{ak_tgt}', '100 ALIAS ST|78701', 'tgt_id', NULL);"
    )
    return ak_src, ak_tgt


async def _run_alias_check(schema: str) -> None:
    await post_stage_fast.validate_raw_alias_integrity(
        native,
        schema,
        "raw_alias",
        is_address_canon_available=True,
        checksum_ranges=None,
        concurrency=2,
        context={},
        run_id=None,
    )


@pytest.mark.asyncio
async def test_active_alias_prefiltered_integrity_detects_violations_and_passes_clean(monkeypatch):
    """Prefiltered CTID alias integrity skips unrelated rows while catching computed-key violations."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(post_stage_fast, "_DEFAULT_ALIAS_CTID_MIN_PAGES", 1)
    table_var: Any = address_batches._TABLE
    token = table_var.set(f'"{schema}"."batch_cache"')
    try:
        ak_src, ak_tgt = await _seed_alias_integrity_fixture(database, schema)
        await _run_alias_check(schema)
        await database.status(
            f"UPDATE {schema}.address_alias_v1 SET source_identity_key = 'stale_id' WHERE source_address_key = '{ak_src}'"
        )
        with pytest.raises(RuntimeError, match="source_identity_mismatch"):
            await _run_alias_check(schema)
        await database.status(
            f"UPDATE {schema}.address_alias_v1 SET source_identity_key = '100 ALIAS ST|78701', "
            f"target_identity_key = 'wrong_tgt' WHERE source_address_key = '{ak_src}'"
        )
        with pytest.raises(RuntimeError, match="target_identity_mismatch"):
            await _run_alias_check(schema)
        await database.status(f"DELETE FROM {schema}.address_archive_v2 WHERE address_key = '{ak_tgt}'")
        with pytest.raises(RuntimeError, match="missing_or_merged_target"):
            await _run_alias_check(schema)
    finally:
        address_batches._TABLE.reset(token)
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_evidence_raw_rows(database: Any, schema: str) -> tuple[str, str]:
    """Seed raw rows and create legacy and parallel evidence stage tables."""
    await database.status(prepare_raw_stage_sql(schema, "raw_ev", unlogged=True))
    await database.status(
        f"""
        INSERT INTO {schema}.raw_ev (
            entity_type, entity_id, npi, type, taxonomy_array, plans_network_array,
            procedures_array, medications_array, first_line, city_name, state_name,
            postal_code, country_code, source_priority, address_source, source_record_id,
            source_id, address_role_id, location_confidence_id, address_precision,
            location_key, updated_at, ptg_plan_array, checksum
        )
        SELECT 'npi', (2000 + i)::text, 2000 + i, 'primary',
               ARRAY[1]::int[], ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[],
               repeat('100 MAIN ST ', 40) || i, 'Austin', 'TX', '78701', 'US',
               1, CASE WHEN i % 4 = 0 THEN 'ptg' ELSE 'nppes' END,
               CASE WHEN i % 4 = 0 THEN 'ptg:srcA:snap1:' || i ELSE 'nppes:' || i END,
               CASE WHEN i % 4 = 0 THEN 7 ELSE 1 END,
               1, 2, 'street',
               'lk_' || lpad(((i * 7) % 13)::text, 4, '0'),
               TIMESTAMP '2026-12-01 00:00:00',
               CASE WHEN i % 6 = 0 THEN ARRAY['P1']::varchar[] ELSE ARRAY[]::varchar[] END,
               i
          FROM generate_series(1, 60) AS i;
        """
    )
    async with database.engine.begin() as conn:
        ev_legacy = native.make_class(EntityAddressEvidence, "legacy", schema)
        ev_parallel = native.make_class(EntityAddressEvidence, "parallel", schema)
        for ev_cls in (ev_legacy, ev_parallel):
            await conn.run_sync(lambda sync_conn, cls=ev_cls: cls.__table__.create(sync_conn))
    return ev_legacy.__tablename__, ev_parallel.__tablename__


async def _assert_empty_bridge_skip(database: Any, schema: str) -> None:
    await database.status(
        f"CREATE TABLE {schema}.stage_bridges ("
        "location_key varchar PRIMARY KEY, npi bigint, aca_plan_array varchar[], aca_network_array varchar[], "
        "plans_network_array int[], procedures_array int[], medications_array int[]);"
    )
    await database.status(
        f"INSERT INTO {schema}.stage_bridges VALUES "
        "('k1', 1001, ARRAY[]::varchar[], ARRAY[]::varchar[], ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[42]::int[])"
    )
    statements = [
        native._SupportStageStatement("plan bridge", "SELECT 1"),
        native._SupportStageStatement("network bridge", "SELECT 2"),
        native._SupportStageStatement("procedure bridge shard 1/2", "SELECT 3"),
        native._SupportStageStatement("medication bridge shard 1/2", "SELECT 4"),
    ]
    filtered = await support_stage._filter_empty_bridge_statements(
        database, schema, "stage_bridges", statements, is_partial=False
    )
    assert [statement.label for statement in filtered] == ["medication bridge shard 1/2"]


@pytest.mark.asyncio
async def test_parallel_evidence_matches_legacy_and_skips_empty_bridges(monkeypatch):
    """Parallel hash-sharded evidence produces dense deterministic IDs and empty bridge probes skip empty arrays."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(evidence_fast, "_DEFAULT_PARALLEL_EVIDENCE_MIN_PAGES", 1)
    try:
        ev_legacy_name, ev_parallel_name = await _seed_evidence_raw_rows(database, schema)
        await database.status(
            support_sql.evidence_from_raw_sql(schema, ev_legacy_name, "raw_ev", source_run_id="20270101", node_id="n1")
        )
        loaded = await evidence_fast.populate_evidence_parallel(
            native,
            evidence_fast.ParallelEvidencePlan(
                db_schema=schema,
                evidence_stage_table=ev_parallel_name,
                raw_table="raw_ev",
                source_run_id="20270101",
                node_id="n1",
                shard_count=4,
            ),
            context={},
        )
        assert loaded == 60
        id_stats = await database.first(
            f"SELECT COUNT(*), COUNT(DISTINCT evidence_id), MIN(evidence_id), MAX(evidence_id) "
            f"FROM {schema}.{ev_parallel_name}"
        )
        assert tuple(id_stats) == (60, 60, 1, 60)
        legacy_payload = await database.scalar(
            f"SELECT jsonb_agg((to_jsonb(t) - 'evidence_id') ORDER BY location_key, source_id, source_record_key) "
            f"FROM {schema}.{ev_legacy_name} t"
        )
        parallel_payload = await database.scalar(
            f"SELECT jsonb_agg((to_jsonb(t) - 'evidence_id') ORDER BY location_key, source_id, source_record_key) "
            f"FROM {schema}.{ev_parallel_name} t"
        )
        assert parallel_payload == legacy_payload
        await _assert_empty_bridge_skip(database, schema)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _create_geo_reference_tables(database: Any, schema: str) -> dict[str, dict[str, Any]]:
    """Create minimal PostGIS and postal reference tables with dependency bindings."""
    for ddl in (
        f"CREATE TABLE {schema}.npi_address (npi bigint, address_key uuid, premise_key uuid, date_added timestamp)",
        f"CREATE TABLE {schema}.mrf_address ("
        "npi bigint, address_key uuid, source_issuer_names varchar[], "
        "source_import_ids varchar[], source_import_dates varchar[], date_added timestamp)",
        f"CREATE TABLE {schema}.doctor_clinician_address (npi bigint, address_key uuid, updated_at timestamp)",
        f"CREATE TABLE {schema}.geo_zip_lookup (zip_code varchar, state varchar, state_name varchar)",
        f"CREATE TABLE {schema}.zip_state (zip varchar, stusps varchar)",
        f"CREATE TABLE {schema}.zcta5 (zcta5ce varchar, the_geom geometry(Polygon, 4269))",
    ):
        await database.status(ddl)
    await database.status(f"INSERT INTO {schema}.geo_zip_lookup VALUES ('78701', 'TX', 'Texas')")
    await database.status(f"INSERT INTO {schema}.zip_state VALUES ('78701', 'TX')")
    await database.status(
        f"INSERT INTO {schema}.zcta5 VALUES ('78701', ST_SetSRID(ST_MakeEnvelope(-98.0, 30.0, -97.0, 31.0), 4269))"
    )
    bindings: dict[str, dict[str, Any]] = {}
    for canonical, table_name in (
        (f"{schema}.npi_address", "npi_address"),
        (f"{schema}.mrf_address", "mrf_address"),
        (f"{schema}.doctor_clinician_address", "doctor_clinician_address"),
        (f"{schema}.geo_zip_lookup", "geo_zip_lookup"),
        ("tiger.zip_state", "zip_state"),
        ("tiger.zcta5", "zcta5"),
    ):
        oid_row = await database.first(
            "SELECT oid::bigint, relfilenode::bigint FROM pg_class WHERE oid = to_regclass(:rel)",
            rel=f"{schema}.{table_name}",
        )
        bindings[canonical] = {
            "schema_name": schema,
            "table_name": table_name,
            "relation_oid": int(oid_row[0]),
            "relfilenode": int(oid_row[1]),
        }
    return bindings


async def _seed_deferred_score_and_geo_fixture(
    database: Any, schema: str, tmp_path: Path
) -> tuple[Path, dict[str, dict[str, Any]], str, str]:
    """Seed two identical unlogged stages, a score TSV, and PostGIS reference tables."""
    async with database.engine.begin() as conn:
        cls_two = native.make_class(EntityAddressUnified, "two_rewrite", schema)
        cls_single = native.make_class(EntityAddressUnified, "single_logged", schema)
        for stage_cls in (cls_two, cls_single):
            table_name = stage_cls.__tablename__
            await conn.run_sync(lambda sync_conn, cls=stage_cls: cls.__table__.create(sync_conn))
            await conn.execute(text(f"ALTER TABLE {schema}.{table_name} SET UNLOGGED"))
            await conn.execute(text(f"ALTER TABLE {schema}.{table_name} ADD COLUMN payer_positive_logits jsonb"))
    bindings = await _create_geo_reference_tables(database, schema)
    ak1 = "00000000-0000-4000-8000-000000000101"
    ak2 = "00000000-0000-4000-8000-000000000102"
    pk1 = "00000000-0000-4000-9000-000000000101"
    await database.status(
        f"INSERT INTO {schema}.npi_address VALUES (1000000001, '{ak1}', '{pk1}', TIMESTAMP '2026-12-01 00:00:00')"
    )
    tbl_two, tbl_single = cls_two.__tablename__, cls_single.__tablename__
    for tbl in (tbl_two, tbl_single):
        await database.status(
            f"""
            INSERT INTO {schema}.{tbl} (
                entity_type, entity_id, npi, location_key, checksum, type,
                first_line, city_name, state_name, postal_code, country_code,
                zip5, state_code, city_norm, address_precision, address_source_mask,
                lat, long, address_key, premise_key, is_telehealth_only, confidence_score
            ) VALUES
            ('npi', '1000000001', 1000000001, 'lk_phys', 1, 'primary',
             repeat('100 MAIN ST ', 80), 'Austin', 'TX', '78701', 'US',
             '78701', 'TX', 'AUSTIN', 'street', 1, 30.26, -97.74, '{ak1}', '{pk1}', false, 40),
            ('npi', '1000000002', 1000000002, 'lk_virt', 2, 'practice',
             repeat('TELEHEALTH ', 80), 'Austin', 'TX', '78701', 'US',
             '78701', 'TX', 'AUSTIN', 'street', 1, 30.26, -97.74, '{ak2}', '{pk1}', true, 50)
            """
        )
    score_file = tmp_path / "scores_00.tsv"
    score_file.write_text(
        'lk_phys\tbldg_1\t3\t2\t1\t2.50\t0.50\tt\t1\t1.75\t88\t3\t{"a":1.2}\n'
        'lk_virt\tbldg_2\t2\t2\t0\t1.50\t0.00\tf\t1\t0.90\t72\t3\t{"b":0.8}\n',
        encoding="utf-8",
    )
    return score_file, bindings, tbl_two, tbl_single


async def _run_parallel_geo_replace(
    database: Any,
    schema: str,
    stage_table: str,
    bindings: dict[str, dict[str, Any]],
    *,
    deferred_score_table: str | None = None,
) -> None:
    cleanup = geo_rewrite.ParallelGeoRewriteCleanup()
    async with database.transaction():
        result = await geo_rewrite.project_geo_assurance_parallel(
            database,
            schema,
            stage_table,
            dependency_bindings=bindings,
            cleanup=cleanup,
            deferred_score_table=deferred_score_table,
            enforce_virtual_only=deferred_score_table is not None,
        )
        assert result is not None
        await geo_rewrite.replace_stage(database, schema, stage_table, result[3])
        cleanup.is_committed = True
    await geo_rewrite.cleanup_parallel_geo_rewrite(database, schema, cleanup)


async def _assert_frozen_index_only_scan(database: Any, schema: str, table_name: str) -> None:
    async with database.acquire_driver() as conn:
        async with conn.transaction():
            await conn.execute("SET LOCAL enable_seqscan = off")
            await conn.execute("SET LOCAL enable_bitmapscan = off")
            plan_raw = await conn.fetchval(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT location_key FROM {schema}.{table_name} "
                "WHERE location_key = 'lk_phys'"
            )
            plan_list = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
            plan_root = plan_list[0]["Plan"]
            assert plan_root["Node Type"] == "Index Only Scan"
            assert plan_root["Heap Fetches"] == 0
            assert plan_root["Actual Rows"] == 1
            assert plan_root.get("Shared Dirtied Blocks", 0) == 0


@pytest.mark.asyncio
async def test_single_logged_write_deferred_scores_and_copy_freeze_parity(monkeypatch, tmp_path: Path):
    """Deferred cs_load + frozen binary COPY geo rewrite matches 2-rewrite path with 0 heap fetches."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(parallel_io, "_DEFAULT_MAX_APPLY_WORKERS", 4)
    monkeypatch.setattr(geo_rewrite, "_DEFAULT_PARALLEL_GEO_MIN_PAGES", 1)
    try:
        if not bool(await database.scalar("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis')")):
            pytest.skip("PostGIS extension required for single-logged-write COPY FREEZE test")
        score_file, bindings, tbl_two, tbl_single = await _seed_deferred_score_and_geo_fixture(
            database, schema, tmp_path
        )
        await parallel_io.apply_scores_to_stage_fast(
            database, schema, tbl_two, (score_file,), expected_rows=2, is_fresh_stage=True, enforce_virtual_only=True
        )
        await _run_parallel_geo_replace(database, schema, tbl_two, bindings)

        outcome = await deferred_apply.prepare_deferred_scores_fast(
            database, schema, tbl_single, (score_file,), expected_rows=2, enforce_virtual_only=True
        )
        assert outcome is not None and outcome.virtual_only_scores_enforced and outcome.deferred_score_table
        await _run_parallel_geo_replace(
            database, schema, tbl_single, bindings, deferred_score_table=outcome.deferred_score_table
        )
        assert await native._stage_table_persistence(schema, tbl_single) == "p"
        leftover = await database.scalar(
            "SELECT COUNT(*) FROM pg_tables WHERE schemaname = :schema AND tablename = :tbl",
            schema=schema,
            tbl=outcome.deferred_score_table,
        )
        assert leftover == 0
        rows_base = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.{tbl_two} t"
        )
        rows_w2 = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.{tbl_single} t"
        )
        assert rows_w2 == rows_base
        await _assert_frozen_index_only_scan(database, schema, tbl_single)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_deferred_score_cleanup_and_locked_fallback_apply(monkeypatch, tmp_path: Path):
    """Deferred score tables clean up on failure/parallel error and apply in-tx without self-lock."""
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(parallel_io, "_DEFAULT_MAX_APPLY_WORKERS", 4)
    try:
        score_file, _bindings, _tbl_two, tbl_single = await _seed_deferred_score_and_geo_fixture(
            database, schema, tmp_path
        )
        # 1. Owner registration + abort cleanup drops deferred table and retires context keys.
        outcome = await deferred_apply.prepare_deferred_scores_fast(
            database, schema, tbl_single, (score_file,), expected_rows=2, enforce_virtual_only=True
        )
        assert outcome is not None and outcome.deferred_score_table
        ctx: dict[str, Any] = {}
        deferred_apply.register_deferred_score_owner(
            schema, outcome.deferred_score_table, ctx, enforce_virtual_only=True
        )
        await deferred_apply.cleanup_deferred_score_table(database, schema, ctx)
        assert "deferred_corroboration_score_table" not in ctx
        assert (
            await database.scalar(
                "SELECT COUNT(*) FROM pg_tables WHERE schemaname = :schema AND tablename = :tbl",
                schema=schema,
                tbl=outcome.deferred_score_table,
            )
            == 0
        )

        # 2. Locked-stage fallback applies deferred scores inside the SHARE ROW EXCLUSIVE tx cleanly.
        outcome_locked = await deferred_apply.prepare_deferred_scores_fast(
            database, schema, tbl_single, (score_file,), expected_rows=2, enforce_virtual_only=True
        )
        assert outcome_locked is not None and outcome_locked.deferred_score_table
        cleanup_tables: list[str] = []
        async with database.transaction():
            await database.status(f"LOCK TABLE {schema}.{tbl_single} IN SHARE ROW EXCLUSIVE MODE;")
            await deferred_apply.apply_deferred_score_table(
                database,
                schema,
                tbl_single,
                outcome_locked.deferred_score_table,
                enforce_virtual_only=True,
                cleanup_temp_tables=cleanup_tables,
            )
        assert cleanup_tables == [outcome_locked.deferred_score_table]
        await geo_rewrite.cleanup_parallel_geo_rewrite(
            database, schema, geo_rewrite.ParallelGeoRewriteCleanup(temp_tables=cleanup_tables, is_committed=True)
        )
        phys_score = await database.scalar(
            f"SELECT confidence_score FROM {schema}.{tbl_single} WHERE location_key = 'lk_phys'"
        )
        virt_score = await database.scalar(
            f"SELECT confidence_score FROM {schema}.{tbl_single} WHERE location_key = 'lk_virt'"
        )
        assert (phys_score, virt_score) == (88, 0)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_overlapped_evidence_fallback_skips_absent_bridges():
    """Evidence-only fallback skips absent bridge models when overlapped loader returns None."""
    from process.addresses.constants import _SupportStagePlan
    from process.addresses.pipeline import post_materialize_phase

    ev_cls = SimpleNamespace(__tablename__="ev_stage_only")
    stmts = support_stage.support_stage_statements(
        "public",
        "stage_tbl",
        {EntityAddressEvidence: ev_cls},
        plan=_SupportStagePlan(source_run_id="20270101", node_id=None, raw_table="raw_tbl", build_network_bridge=False),
    )
    assert [stmt.label for stmt in stmts] == ["support tables", "evidence"]

    called_maps: list[dict[Any, Any]] = []

    async def _fake_populate(_schema, _stage, cls_map, **_kwargs):
        called_maps.append(dict(cls_map))
        return {EntityAddressEvidence.__tablename__: 7}

    done_task: asyncio.Task[int | None] = asyncio.create_task(asyncio.sleep(0, result=None))
    release = asyncio.Event()
    release.set()
    handle = evidence_fast.OverlappedEvidenceHandle(task=done_task, raw_read_done=release, evidence_stage_cls=ev_cls)
    fake_state: Any = SimpleNamespace(
        db_schema="public",
        stage_table="stage_tbl",
        raw_table="raw_tbl",
        import_date="20270101",
        available_relation_map={},
        support_stage_class_map={EntityAddressEvidence: ev_cls},
        context={"evidence_stage_prepopulated": True},
        run_id="r1",
    )
    support_counts: dict[str, int] = {}
    await post_materialize_phase._finalize_overlapped_evidence_counts(
        fake_state, handle, support_counts, populate_fn=_fake_populate, node_id=None
    )
    assert support_counts == {EntityAddressEvidence.__tablename__: 7}
    assert called_maps == [{EntityAddressEvidence: ev_cls}]


@pytest.mark.asyncio
async def test_parallel_geo_copy_failure_registers_deferred_score_cleanup(monkeypatch):
    """Parallel geo copy registers deferred_score_table before execution so copy failures drop it."""
    cleanup = geo_rewrite.ParallelGeoRewriteCleanup()
    monkeypatch.setattr(
        geo_rewrite,
        "_probe_parallel_geo_eligibility",
        AsyncMock(return_value=(("location_key",), 2, "00000001-00000001-1", 1)),
    )
    monkeypatch.setattr(geo_rewrite, "_execute_parallel_geo_copy", AsyncMock(side_effect=RuntimeError("boom")))
    monkeypatch.setattr(parallel_io, "_can_use_parallel_pool", lambda _db: True)
    monkeypatch.setattr(parallel_io, "_pool_worker_budget", lambda _db, n: n)
    monkeypatch.setattr(parallel_io, "_available_pool_connections", lambda _db: 4)
    with pytest.raises(RuntimeError, match="boom"):
        await geo_rewrite.project_geo_assurance_parallel(
            SimpleNamespace(engine=object(), acquire_driver=lambda: None),
            "public",
            "stage_tbl",
            dependency_bindings=None,
            cleanup=cleanup,
            deferred_score_table="cs_load_fail123",
            enforce_virtual_only=True,
        )
    assert "cs_load_fail123" in cleanup.temp_tables


@pytest.mark.asyncio
async def test_evidence_shard_worker_failure_drains_siblings(monkeypatch):
    """A failing evidence shard worker cancels and drains sibling workers before propagating."""
    sibling_started = asyncio.Event()
    cancelled_flags: list[bool] = []

    async def _fake_worker(_db, _sem, _snap, insert_sql: str) -> int:
        if "= 0;" in insert_sql:
            await sibling_started.wait()
            raise RuntimeError("shard_zero_failed")
        sibling_started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled_flags.append(True)
            raise
        return 1

    monkeypatch.setattr(evidence_fast, "_run_evidence_shard_worker", _fake_worker)
    plan = evidence_fast.ParallelEvidencePlan("public", "ev_tbl", "raw_tbl", "20270101", None, shard_count=2)
    with pytest.raises(RuntimeError, match="shard_zero_failed"):
        await evidence_fast._gather_evidence_shard_workers(
            SimpleNamespace(db=None), plan, [(0, 0, 1), (1, 1, 1)], "00000001-00000001-1", 2
        )
    assert cancelled_flags == [True]

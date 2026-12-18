# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL and Rust parity tests for entity-address-unified Gen 45 speedups."""

from __future__ import annotations

import asyncio
import datetime as dt
import importlib
import json
import os
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_rust_runner as rust_runner
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_post_stage_fast as post_stage_fast
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection

native = importlib.import_module("process.entity_address_unified")
_REPO_ROOT = Path(__file__).resolve().parents[1]


def _compiled_corroboration_binary() -> Path | None:
    env_bin = os.getenv("HLTHPRT_ADDRESS_CORROBORATION_BIN", "").strip()
    if env_bin and Path(env_bin).is_file():
        return Path(env_bin)
    for rel in (
        "support/ptg2_scanner/target/release/address_corroboration_score",
        "support/ptg2_scanner/target/debug/address_corroboration_score",
    ):
        candidate = _REPO_ROOT / rel
        if candidate.is_file():
            return candidate
    return None


def _run_scorer(binary: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    result = subprocess.run([str(binary), *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise AssertionError(
            f"Rust scorer exited {result.returncode}: stdout={result.stdout!r} stderr={result.stderr!r}"
        )
    return result


def _write_split_tsv(tmp_path: Path, stem: str, rows: list[str], split_at: int) -> tuple[Path, Path, Path]:
    full_path = tmp_path / f"{stem}_full.tsv"
    part_a = tmp_path / f"{stem}_0.tsv"
    part_b = tmp_path / f"{stem}_1.tsv"
    full_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    part_a.write_text("\n".join(rows[:split_at]) + "\n", encoding="utf-8")
    part_b.write_text("\n".join(rows[split_at:]) + "\n", encoding="utf-8")
    return full_path, part_a, part_b


def _seed_synthetic_corroboration_tsvs(tmp_path: Path) -> dict[str, Path]:
    stage_rows = [
        f"loc_{i:04d}\t{1000000000 + (i % 40)}\t{100 + (i % 20)} Main St\t"
        f"{'Ste ' + str(i % 3) if i % 3 else '\\N'}\t787{(i % 9):02d}\t"
        f"00000000-0000-0000-0001-{(i % 15) + 1:012d}\t00000000-0000-0000-0000-{(i % 25) + 1:012d}\t"
        f"practice\t1\t2026-10-01\tTX\t30.{20 + (i % 9)}\t-97.{70 + (i % 9)}\tstreet\tindividual\t2026-10-15"
        for i in range(200)
    ]
    fhir_rows = [
        f"{1000000000 + (i % 40)}\t{100 + (i % 20)} Main St\t{'Ste ' + str(i % 3) if i % 3 else '\\N'}\t"
        f"787{(i % 9):02d}\t00000000-0000-0000-0001-{(i % 15) + 1:012d}\t"
        f"00000000-0000-0000-0000-{(i % 25) + 1:012d}\tsrc_{i % 6}"
        for i in range(360)
    ]
    mrf_rows = [
        f"{1000000000 + (i % 40)}\t{100 + (i % 20)} Main St\t\\N\t787{(i % 9):02d}\t"
        f"00000000-0000-0000-0000-{(i % 25) + 1:012d}\t{100 + (i % 5)}\tIssuer {i % 5}\t"
        f"https://example.test/mrf/{i % 5}\t00000000-0000-0000-0001-{(i % 15) + 1:012d}"
        for i in range(420)
    ]
    stage_full, stage_a, stage_b = _write_split_tsv(tmp_path, "stage", stage_rows, 97)
    fhir_full, fhir_a, fhir_b = _write_split_tsv(tmp_path, "fhir", fhir_rows, 181)
    mrf_full, mrf_a, mrf_b = _write_split_tsv(tmp_path, "mrf", mrf_rows, 211)
    fhir_sources = tmp_path / "fhir_sources.tsv"
    fhir_sources.write_text(
        "\n".join(
            f"src_{k}\tOrg {k % 4}\thttps://fhir{k % 4}.example.test/api\t2026-11-01T00:00:00.000000\tt"
            for k in range(6)
        )
        + "\n",
        encoding="utf-8",
    )
    issuer_parents = tmp_path / "issuer_parents.tsv"
    issuer_parents.write_text(
        "\n".join(f"{100 + k}\tCompany {k % 3}\tGroup {k % 3}" for k in range(5)) + "\n", encoding="utf-8"
    )
    hospitals = tmp_path / "hospitals.tsv"
    hospitals.write_text("00000000-0000-0000-0000-000000000001\n", encoding="utf-8")
    aliases = tmp_path / "aliases.tsv"
    aliases.write_text(
        "1000000001\t00000000-0000-0000-0000-000000000024\t00000000-0000-0000-0000-000000000002\n", encoding="utf-8"
    )
    return {
        "stage_full": stage_full,
        "stage_a": stage_a,
        "stage_b": stage_b,
        "fhir_full": fhir_full,
        "fhir_a": fhir_a,
        "fhir_b": fhir_b,
        "mrf_full": mrf_full,
        "mrf_a": mrf_a,
        "mrf_b": mrf_b,
        "fhir_sources": fhir_sources,
        "issuer_parents": issuer_parents,
        "hospitals": hospitals,
        "aliases": aliases,
    }


def _scorer_common_args(paths_by_name: dict[str, Path]) -> list[str]:
    return [
        "--fhir-sources",
        str(paths_by_name["fhir_sources"]),
        "--issuer-parents",
        str(paths_by_name["issuer_parents"]),
        "--hospitals",
        str(paths_by_name["hospitals"]),
        "--office-aliases",
        str(paths_by_name["aliases"]),
        "--recent-cutoff",
        "2026-06-01",
        "--stale-primary-cutoff",
        "2025-01-01",
        "--shards",
        "8",
        "--sample-mod",
        "1",
        "--clone-min-pairs",
        "5",
    ]


def _run_scorer_single_and_sharded(
    binary: Path, tmp_path: Path, paths_by_name: dict[str, Path]
) -> tuple[Path, Path, Path, Path]:
    """Run the corroboration scorer in 1-thread single-file mode and 8-thread sharded mode."""
    common_args = _scorer_common_args(paths_by_name)
    out_single, stats_single = tmp_path / "scores_single.tsv", tmp_path / "stats_single.json"
    single_args = [
        "--stage",
        str(paths_by_name["stage_full"]),
        "--fhir",
        str(paths_by_name["fhir_full"]),
        "--mrf",
        str(paths_by_name["mrf_full"]),
        "--work-dir",
        str(tmp_path / "work_1"),
        "--scores-out",
        str(out_single),
        "--stats-out",
        str(stats_single),
        "--threads",
        "1",
        *common_args,
    ]
    _run_scorer(binary, single_args)
    shards_dir, stats_multi = tmp_path / "scores_shards", tmp_path / "stats_multi.json"
    multi_args = [
        "--stage",
        str(paths_by_name["stage_a"]),
        "--stage",
        str(paths_by_name["stage_b"]),
        "--fhir",
        str(paths_by_name["fhir_a"]),
        "--fhir",
        str(paths_by_name["fhir_b"]),
        "--mrf",
        str(paths_by_name["mrf_a"]),
        "--mrf",
        str(paths_by_name["mrf_b"]),
        "--work-dir",
        str(tmp_path / "work_8"),
        "--scores-shards-dir",
        str(shards_dir),
        "--stats-out",
        str(stats_multi),
        "--threads",
        "8",
        *common_args,
    ]
    _run_scorer(binary, multi_args)
    return out_single, stats_single, shards_dir, stats_multi


def test_rust_scorer_parallel_threads_and_sharded_io_bit_for_bit_parity(tmp_path: Path):
    """Multi-file parallel ingest + sharded score output matches 1-thread single-file output bit-for-bit."""
    binary = _compiled_corroboration_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built")
    paths_by_name = _seed_synthetic_corroboration_tsvs(tmp_path)
    out_single, stats_single, shards_dir, stats_multi = _run_scorer_single_and_sharded(binary, tmp_path, paths_by_name)
    single_lines = sorted(out_single.read_text(encoding="utf-8").splitlines())
    shard_lines = sorted(
        line for sf in sorted(shards_dir.glob("scores_*.tsv")) for line in sf.read_text(encoding="utf-8").splitlines()
    )
    assert len(single_lines) == 200 and shard_lines == single_lines
    report_1 = json.loads(stats_single.read_text(encoding="utf-8"))
    report_8 = json.loads(stats_multi.read_text(encoding="utf-8"))
    assert (report_8["total_stage_rows_in"], report_8["total_fhir_rows_in"], report_8["total_mrf_rows_in"]) == (
        200,
        360,
        420,
    )
    report_1.pop("elapsed_seconds", None)
    report_8.pop("elapsed_seconds", None)
    assert report_8 == report_1


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


async def _connect_local_db(monkeypatch):
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_gen45_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    return database, schema


_SAME_PROVIDER_SEED_ROWS = [
    (
        "g1_donor",
        "npi",
        "1001",
        1001,
        None,
        "00000000-0000-0000-0000-000000000001",
        "555-0100",
        "5550100",
        "12",
        "555-0199",
        "5550199",
        "9",
        30.25,
        -97.75,
        3,
        dt.datetime(2026, 10, 2),
    ),
    (
        "g1_empty",
        "npi",
        "1001",
        1001,
        None,
        "00000000-0000-0000-0000-000000000001",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        dt.datetime(2026, 10, 1),
    ),
    (
        "g2_a",
        "npi",
        "1002",
        None,
        1002,
        "00000000-0000-0000-0000-000000000002",
        "555-1111",
        None,
        "1",
        None,
        None,
        None,
        31.0,
        -98.0,
        2,
        dt.datetime(2026, 10, 5),
    ),
    (
        "g2_b",
        "npi",
        "1002",
        None,
        1002,
        "00000000-0000-0000-0000-000000000002",
        "555-2222",
        "5552222",
        "2",
        None,
        None,
        None,
        32.0,
        -99.0,
        2,
        dt.datetime(2026, 10, 5),
    ),
    (
        "g2_c",
        "npi",
        "1002",
        None,
        1002,
        "00000000-0000-0000-0000-000000000002",
        None,
        None,
        None,
        None,
        None,
        None,
        0.0,
        0.0,
        1,
        None,
    ),
    (
        "g3_half",
        "npi",
        "1003",
        None,
        None,
        "00000000-0000-0000-0000-000000000003",
        "555-3333",
        "5553333",
        None,
        None,
        None,
        None,
        40.5,
        None,
        4,
        dt.datetime(2026, 10, 3),
    ),
    (
        "g3_target",
        "npi",
        "1003",
        None,
        None,
        "00000000-0000-0000-0000-000000000003",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        dt.datetime(2026, 10, 1),
    ),
    (
        "g4_bad_singleton",
        "npi",
        "1004",
        1004,
        None,
        "00000000-0000-0000-0000-000000000004",
        None,
        None,
        None,
        None,
        None,
        None,
        0.0,
        0.0,
        1,
        dt.datetime(2026, 10, 1),
    ),
    (
        "g5_ok_singleton",
        "npi",
        "1005",
        1005,
        None,
        "00000000-0000-0000-0000-000000000005",
        "555-5555",
        "5555555",
        None,
        None,
        None,
        None,
        33.0,
        -96.0,
        2,
        dt.datetime(2026, 10, 1),
    ),
    (
        "g6_null_ak",
        "npi",
        "1006",
        1006,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        dt.datetime(2026, 10, 1),
    ),
    (
        "g6_org",
        "org",
        "org_1",
        None,
        None,
        "00000000-0000-0000-0000-000000000006",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        dt.datetime(2026, 10, 1),
    ),
]


@pytest.mark.asyncio
async def test_same_provider_backfill_fast_exact_row_and_count_parity(monkeypatch):
    """Parallel delta + Tid Scan UPDATE matches baseline SQL rowcount and every column."""
    database, schema = await _connect_local_db(monkeypatch)
    try:
        cols_ddl = (
            "location_key varchar PRIMARY KEY, entity_type varchar, entity_id varchar, npi bigint, "
            "inferred_npi bigint, address_key uuid, telephone_number varchar, phone_number varchar, "
            "phone_extension varchar, fax_number varchar, fax_number_digits varchar, fax_extension varchar, "
            "lat numeric, long numeric, source_count integer, updated_at timestamp"
        )
        for tbl in ("stage_baseline", "stage_fast"):
            await database.status(f"CREATE UNLOGGED TABLE {schema}.{tbl} ({cols_ddl})")
        async with database.acquire_driver() as raw_conn:
            for tbl in ("stage_baseline", "stage_fast"):
                await raw_conn.executemany(
                    f"INSERT INTO {schema}.{tbl} VALUES ($1,$2,$3,$4,$5,$6::uuid,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::timestamp)",
                    _SAME_PROVIDER_SEED_ROWS,
                )
        baseline_count = int(
            await database.status(native._backfill_same_provider_address_fields_sql(schema, "stage_baseline")) or 0
        )
        fast_count = await post_stage_fast.run_same_provider_backfill_fast(
            native, schema, "stage_fast", native._backfill_same_provider_address_fields_sql(schema, "stage_fast")
        )
        assert fast_count == baseline_count
        rows_base = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_baseline t"
        )
        rows_fast = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_fast t"
        )
        assert rows_fast == rows_base
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_coordinate_repair_fixtures(database, schema: str) -> None:
    await database.status(
        f"""
        CREATE TABLE {schema}.address_archive_v2 (
            address_key uuid PRIMARY KEY, merged_into uuid, identity_version integer, precision varchar,
            line1_norm varchar, city_norm varchar, state_code varchar, zip5 varchar, country_code varchar,
            lat numeric, long numeric
        )
        """
    )
    await database.status(
        f"""
        INSERT INTO {schema}.address_archive_v2 VALUES
        ('00000000-0000-0000-0000-000000000010', NULL, 2, 'street', '100 MAIN ST', 'AUSTIN', 'TX', '78701', 'US', 30.26, -97.74),
        ('00000000-0000-0000-0000-000000000020', NULL, 2, 'street', '200 OAK AVE', 'AUSTIN', 'TX', '78702', 'US', NULL, NULL),
        ('00000000-0000-0000-0000-000000000021', NULL, 1, 'street', '200 OAK AVE', 'AUSTIN', 'TX', '78702', 'US', 30.27, -97.72),
        ('00000000-0000-0000-0000-000000000030', NULL, 2, 'street', '300 ELM ST', 'AUSTIN', 'TX', '78703', 'US', NULL, NULL),
        ('00000000-0000-0000-0000-000000000031', NULL, 1, 'street', '300 ELM ST', 'AUSTIN', 'TX', '78703', 'US', 30.28, -97.71),
        ('00000000-0000-0000-0000-000000000032', NULL, 1, 'street', '300 ELM ST', 'AUSTIN', 'TX', '78703', 'US', 30.29, -97.70)
        """
    )
    stage_ddl = (
        "location_key varchar PRIMARY KEY, address_key uuid, address_precision varchar, lat numeric, long numeric"
    )
    await database.status(f"CREATE UNLOGGED TABLE {schema}.stage_clean ({stage_ddl})")
    await database.status(
        f"INSERT INTO {schema}.stage_clean VALUES ('ok_1', '00000000-0000-0000-0000-000000000010', 'street', 30.26, -97.74), "
        "('pobox_null', NULL, 'city_zip', NULL, NULL)"
    )
    await database.status(f"CREATE UNLOGGED TABLE {schema}.stage_dirty ({stage_ddl})")
    await database.status(
        f"""
        INSERT INTO {schema}.stage_dirty VALUES
        ('same_key', '00000000-0000-0000-0000-000000000010', 'street', NULL, NULL),
        ('inherit_ok', '00000000-0000-0000-0000-000000000020', 'street', NULL, NULL),
        ('inherit_ambig', '00000000-0000-0000-0000-000000000030', 'street', NULL, NULL),
        ('invalid_zero', NULL, 'street', 0.0, 0.0)
        """
    )


@pytest.mark.asyncio
async def test_post_build_coordinate_scope_zero_and_nonzero_parity(monkeypatch):
    """Parallel coordinate passes skip zero-match stages (even with NULL coords) and match baseline when dirty."""
    database, schema = await _connect_local_db(monkeypatch)
    try:
        await _seed_coordinate_repair_fixtures(database, schema)
        async with post_stage_fast.post_build_coordinate_scope(
            native, schema, "stage_clean", coordinate_scope_table=None
        ) as exec_clean:
            assert await exec_clean.archive_backfill("") == 0
            assert await exec_clean.inherit_archive(schema, "stage_clean", None) == {
                "inherited_rows": 0,
                "ambiguous_rows": 0,
            }
            assert await exec_clean.clear_invalid("") == 0

        async with post_stage_fast.post_build_coordinate_scope(
            native, schema, "stage_dirty", coordinate_scope_table=None
        ) as exec_dirty:
            assert await exec_dirty.archive_backfill("") == 1
            assert await exec_dirty.inherit_archive(schema, "stage_dirty", None) == {
                "inherited_rows": 1,
                "ambiguous_rows": 1,
            }
            assert await exec_dirty.clear_invalid("") == 1

        final_rows = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_dirty t"
        )
        by_key = {stage_row["location_key"]: stage_row for stage_row in final_rows}
        assert by_key["same_key"]["lat"] == 30.26 and by_key["inherit_ok"]["lat"] == 30.27
        assert by_key["inherit_ambig"]["lat"] is None
        assert by_key["invalid_zero"]["lat"] is None and by_key["invalid_zero"]["long"] is None
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_alias_integrity_fixtures(database, schema: str) -> None:
    await database.status(
        f"CREATE TABLE {schema}.address_alias_v1 (source_address_key uuid PRIMARY KEY, target_address_key uuid NOT NULL, "
        "source_identity_key text, target_identity_key text, revoked_at timestamp)"
    )
    await database.status(
        f"CREATE TABLE {schema}.address_archive_v2 (address_key uuid PRIMARY KEY, identity_key text, merged_into uuid)"
    )
    await database.status(
        f"CREATE UNLOGGED TABLE {schema}.raw_stage (address_key uuid, address_source varchar, first_line varchar, "
        "second_line varchar, city_name varchar, state_name varchar, postal_code varchar, country_code varchar, checksum integer)"
    )
    await database.status(
        f"""
        INSERT INTO {schema}.raw_stage
        SELECT ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid,
               'nppes', repeat('100 MAIN ST ', 120) || i, NULL, 'AUSTIN', 'TX', '78701', 'US', i
          FROM generate_series(1, 60) AS i
        """
    )
    await database.status(
        f"INSERT INTO {schema}.address_alias_v1 VALUES "
        "('00000000-0000-0000-0000-000000000005', '00000000-0000-0000-0000-000000009999', NULL, 't', now())"
    )


@pytest.mark.asyncio
async def test_alias_integrity_fast_zero_skip_and_ctid_range_parity(monkeypatch):
    """Alias validation skips when no active alias exists and detects violations via snapshot-pinned ctid ranges."""
    database, schema = await _connect_local_db(monkeypatch)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_ALIAS_CTID_MIN_PAGES", "1")
    try:
        await _seed_alias_integrity_fixtures(database, schema)
        context_by_key: dict = {}
        await native._validate_raw_alias_integrity(
            schema,
            "raw_stage",
            is_address_canon_available=False,
            checksum_ranges=[(0, 30), (30, 61)],
            concurrency=4,
            context=context_by_key,
        )
        assert context_by_key["phase_timings"]["entity-address-unified validating aliases"]["count"] == 1

        await database.status(
            f"UPDATE {schema}.address_alias_v1 SET revoked_at = NULL "
            "WHERE source_address_key = '00000000-0000-0000-0000-000000000005'"
        )
        with pytest.raises(RuntimeError, match="kind=missing_or_merged_target"):
            await native._validate_raw_alias_integrity(
                schema,
                "raw_stage",
                is_address_canon_available=False,
                checksum_ranges=[(0, 30), (30, 61)],
                concurrency=4,
            )
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _create_unified_stage_copies(database, schema: str, table_names: tuple[str, ...]) -> None:
    from db.models.entity_address_unified import EntityAddressUnified

    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        for tbl in table_names:
            await conn.run_sync(
                lambda sync_conn, name=tbl: EntityAddressUnified.__table__.to_metadata(
                    EntityAddressUnified.__table__.metadata, schema=schema, name=name
                ).create(sync_conn)
            )


def _minimal_corroboration_config(*, is_fresh_stage: bool) -> rust_runner.RustCorroborationConfig:
    return rust_runner.RustCorroborationConfig(
        has_overlay=False,
        has_source=False,
        has_dataset=False,
        has_eligible_column=False,
        has_overlay_premise=False,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        alias_query="SELECT 0::bigint, ''::text, ''::text WHERE false",
        overlay_table="provider_directory_address_overlay",
        is_fresh_stage=is_fresh_stage,
    )


@pytest.mark.asyncio
async def test_parallel_corroboration_export_and_compact_score_apply_parity(monkeypatch, tmp_path: Path):
    """Parallel snapshot-synchronized COPY export + zero-bloat compact score rewrite matches baseline."""
    binary = _compiled_corroboration_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built")
    database, schema = await _connect_local_db(monkeypatch)
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_APPLY_WORKERS", "4")
    try:
        await _create_unified_stage_copies(database, schema, ("stage_baseline", "stage_compact"))
        for tbl in ("stage_baseline", "stage_compact"):
            await database.status(f"ALTER TABLE {schema}.{tbl} ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")
            await database.status(
                f"""
                INSERT INTO {schema}.{tbl} (
                    location_key, entity_type, entity_id, npi, address_key, premise_key,
                    type, checksum, first_line, city_name, state_code, zip5
                )
                SELECT 'loc_' || i, CASE WHEN i <= 70 THEN 'npi' ELSE 'org' END,
                       CASE WHEN i <= 70 THEN (1000000000 + i)::text ELSE 'org_' || i END,
                       CASE WHEN i <= 70 THEN 1000000000 + i ELSE NULL END,
                       ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid,
                       ('00000000-0000-0000-0001-' || lpad(i::text, 12, '0'))::uuid,
                       'practice', i, repeat('100 Main St ', 120) || i, 'Austin', 'TX', '78701'
                  FROM generate_series(1, 80) AS i
                """
            )
        await database.status(f"ALTER TABLE {schema}.stage_compact SET UNLOGGED")
        rep_base = await rust_runner.run_rust_payer_corroboration(
            binary, schema, "stage_baseline", _minimal_corroboration_config(is_fresh_stage=False), database=database
        )
        rep_compact = await rust_runner.run_rust_payer_corroboration(
            binary, schema, "stage_compact", _minimal_corroboration_config(is_fresh_stage=True), database=database
        )
        assert rep_compact["total_stage_rows"] == rep_base["total_stage_rows"] == 70
        rows_base = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_baseline t"
        )
        rows_compact = await database.scalar(
            f"SELECT jsonb_agg(to_jsonb(t) ORDER BY location_key) FROM {schema}.stage_compact t"
        )
        assert rows_compact == rows_base
        assert await native._stage_table_persistence(schema, "stage_compact") == "u"
        assert await native._is_location_primary_key_validated(schema, "stage_compact")

        orphan_file = tmp_path / "orphan_scores.tsv"
        orphan_file.write_text("loc_orphan\tbldg_x\t0\t0\t0\t0\t0\tf\t\\N\t-0.5\t38\t1\t{}\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="orphan location_key"):
            await parallel_io.apply_scores_to_stage_fast(
                database, schema, "stage_compact", (orphan_file,), expected_rows=1, is_fresh_stage=True
            )
        assert await database.scalar(f"SELECT COUNT(*) FROM {schema}.stage_compact") == 80
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


def test_materialize_geo_assurance_sql_omits_order_by_for_update_only():
    """Update-only projection skips the wasted ORDER BY stage_ctid sort."""
    with_order = native._materialize_geo_assurance_sql("mrf", "entity_address_unified_stage", order_by_ctid=True)
    without_order = native._materialize_geo_assurance_sql("mrf", "entity_address_unified_stage", order_by_ctid=False)
    assert "ORDER BY stage_ctid" in with_order and "ORDER BY stage_ctid" not in without_order


@pytest.mark.asyncio
async def test_geo_gather_and_drain_cancels_siblings_and_propagates_error():
    """Failing parallel geo worker cancels sibling tasks cleanly without masking the root error."""
    cancelled_events: list[str] = []

    async def _slow_sibling() -> int:
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            cancelled_events.append("cancelled")
            raise
        return 1

    async def _failing_worker() -> int:
        await asyncio.sleep(0.01)
        raise RuntimeError("boom_geo_worker")

    with pytest.raises(RuntimeError, match="boom_geo_worker"):
        await geo_rewrite._gather_and_drain([_slow_sibling(), _failing_worker()])
    assert cancelled_events == ["cancelled"]


@pytest.mark.asyncio
async def test_parallel_geo_rewrite_eligibility_and_cleanup_local_postgres(monkeypatch):
    """Non-PostGIS PG test verifying eligibility probe, validation, and rollback/commit cleanup."""
    database, schema = await _connect_local_db(monkeypatch)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_GEO_REWRITE_PARALLEL_MIN_PAGES", "1")
    try:
        await _create_unified_stage_copies(database, schema, ("stage_geo_a",))
        await database.status(f"ALTER TABLE {schema}.stage_geo_a SET UNLOGGED")
        await database.status(
            f"INSERT INTO {schema}.stage_geo_a (location_key, entity_type, entity_id, type, checksum, first_line) "
            "SELECT 'k_' || i, 'npi', (1000 + i)::text, 'practice', i, repeat('x', 1500) FROM generate_series(1, 20) AS i"
        )
        async with database.transaction():
            probed = await geo_rewrite._probe_parallel_geo_eligibility(database, schema, "stage_geo_a")
        assert probed is not None and probed[1] >= 2 and probed[3] == 20
        await database.status(f"UPDATE {schema}.stage_geo_a SET geo_assurance_version = 1 WHERE location_key = 'k_1'")
        async with database.transaction():
            assert await geo_rewrite._probe_parallel_geo_eligibility(database, schema, "stage_geo_a") is None

        await database.status(
            f"CREATE TABLE {schema}.stage_geo_compact (LIKE {schema}.stage_geo_a INCLUDING ALL EXCLUDING INDEXES)"
        )
        await database.status(
            f"INSERT INTO {schema}.stage_geo_compact (location_key, entity_type, entity_id, type, checksum, "
            "geo_assurance_version, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent) "
            "SELECT 'k_' || i, 'npi', (1000 + i)::text, 'practice', i, 1, 0, false, false FROM generate_series(1, 20) AS i"
        )
        assert await geo_rewrite._finalize_and_validate_compact_geo(database, schema, "stage_geo_compact", 20) == (
            20,
            0,
        )
        await database.status(f"CREATE UNLOGGED TABLE {schema}.geo_ev_tmp (x int)")
        cleanup = geo_rewrite.ParallelGeoRewriteCleanup(
            compact_table="stage_geo_compact", is_compact_created=True, temp_tables=["geo_ev_tmp"], is_committed=False
        )
        await geo_rewrite.cleanup_parallel_geo_rewrite(database, schema, cleanup)
        assert not await native._has_table(schema, "stage_geo_compact")
        assert not await native._has_table(schema, "geo_ev_tmp")
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_postgis_geo_failure_paths(database, bindings, original, monkeypatch) -> None:
    from tests.test_entity_address_geo_rewrite import _FRESH, _STAGE, _read_rows

    with monkeypatch.context() as fault:
        fault.setattr(native.prepared_doctors, "_geo_assurance_candidate_receipt_sql", lambda *a, **k: "SELECT NULL")
        with pytest.raises(RuntimeError, match="disappeared before receipt"):
            await native._project_geo_assurance_transaction(
                "mrf", _STAGE, force=False, dependency_bindings=bindings, context=dict(_FRESH)
            )
    assert (
        await native._stage_table_persistence("mrf", _STAGE) == "u" and await _read_rows(database, _STAGE) == original
    )

    async with database.engine.begin() as reader:
        await reader.execute(text(f"SELECT location_key FROM mrf.{_STAGE} LIMIT 1"))
        with pytest.raises(DBAPIError) as failed:
            await native._project_geo_assurance_transaction(
                "mrf", _STAGE, force=False, dependency_bindings=bindings, context=dict(_FRESH)
            )
        assert failed.value.orig.sqlstate == "55P03"
    assert await _read_rows(database, _STAGE) == original


@pytest.mark.asyncio
async def test_parallel_geo_rewrite_parity_and_rollback_with_postgis(monkeypatch):
    """Full parallel geo rewrite matches single-tx rewrite, rolls back on receipt failure, and fails 55P03 if busy."""
    from tests.test_entity_address_geo_rewrite import _FRESH, _STAGE, _prepare_stage, _read_rows
    from tests.test_entity_address_snapshot_destination import _owned_native_database

    dsn, _ = _native_test_connection()
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_GEO_REWRITE_PARALLEL_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_GEO_REWRITE_WORKERS", "2")
    monkeypatch.setenv("HLTHPRT_DB_POOL_SIZE", "6")
    async with _owned_native_database(dsn, monkeypatch) as database:
        if not await database.scalar("SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'postgis')"):
            pytest.skip("PostGIS extension not installed in local PostgreSQL")
        bindings = await _prepare_stage(database, monkeypatch)
        await database.status(
            f"INSERT INTO mrf.{_STAGE} (location_key, entity_type, entity_id, type, checksum, first_line) "
            "SELECT 'pad_' || i, 'provider', 'p_' || i, 'practice', i, repeat('x', 1500) FROM generate_series(1, 30) AS i"
        )
        await database.status(
            f"TRUNCATE mrf.entity_address_unified; INSERT INTO mrf.entity_address_unified SELECT * FROM mrf.{_STAGE}"
        )
        original = await _read_rows(database, _STAGE)
        await native._project_geo_assurance_transaction(
            "mrf", "entity_address_unified", force=True, dependency_bindings=bindings, context={}
        )
        expected = await _read_rows(database, "entity_address_unified")
        parallel_hits: list[int] = []
        orig_parallel = geo_rewrite.project_geo_assurance_parallel

        async def _spy_parallel(*args, **kwargs):
            result = await orig_parallel(*args, **kwargs)
            if result is not None:
                parallel_hits.append(1)
            return result

        monkeypatch.setattr(geo_rewrite, "project_geo_assurance_parallel", _spy_parallel)
        await _assert_postgis_geo_failure_paths(database, bindings, original, monkeypatch)
        context_by_key = dict(_FRESH)
        projected, invalid, _, forced = await native._project_geo_assurance_transaction(
            "mrf", _STAGE, force=False, dependency_bindings=bindings, context=context_by_key
        )
        assert (projected, invalid, forced) == (35, 0, True) and parallel_hits
        assert context_by_key["geo_assurance_direct_logged"] is True
        assert await native._stage_table_persistence("mrf", _STAGE) == "p"
        assert await _read_rows(database, _STAGE) == expected


def test_alias_export_job_enables_gather_parallelism_only_when_stage_sharded(monkeypatch, tmp_path: Path):
    """Unsharded alias query enables Gather parallelism on large sharded stages while ctid shards stay at 0."""
    from process import address_corroboration_scoring as scoring

    monkeypatch.delenv("HLTHPRT_ADDRESS_CORROBORATION_ALIAS_PARALLEL_WORKERS", raising=False)
    ctx = parallel_io._ShardedJobContext(
        db_schema="mrf",
        stage_table="stage_tbl",
        config=_minimal_corroboration_config(is_fresh_stage=True),
        overlay_config=scoring.FhirOverlayExportConfig(
            has_dataset_table=False,
            has_source_table=False,
            has_overlay_premise_key=False,
        ),
        precompute=parallel_io._CoordinatorPrecompute(None, "integer", None),
        temp_dir=tmp_path,
    )
    ranges_by_stream = {"stage": [(None, 10), (10, None)], "fhir": [(None, None)], "mrf": [(None, None)]}
    jobs, _ = parallel_io._build_sharded_jobs(ctx, ranges_by_stream)
    assert jobs[0].stream_name == "aliases" and jobs[0].parallel_workers == 4
    assert all(job.parallel_workers == 0 for job in jobs[1:])

    for raw_value, expected in (("", 4), ("not-an-int", 4), ("0", 0), ("99", 8)):
        monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_ALIAS_PARALLEL_WORKERS", raw_value)
        override_jobs, _ = parallel_io._build_sharded_jobs(ctx, ranges_by_stream)
        assert override_jobs[0].parallel_workers == expected

    monkeypatch.delenv("HLTHPRT_ADDRESS_CORROBORATION_ALIAS_PARALLEL_WORKERS", raising=False)
    unsharded_jobs, _ = parallel_io._build_sharded_jobs(
        ctx, {"stage": [(None, None)], "fhir": [(None, None)], "mrf": [(None, None)]}
    )
    assert all(job.parallel_workers == 0 for job in unsharded_jobs)


def _install_tight_idle_timeout(database, monkeypatch) -> None:
    """Wrap database.acquire_driver so every connection starts with an 80ms idle-in-transaction timeout."""
    from contextlib import asynccontextmanager

    orig_acquire = database.acquire_driver

    @asynccontextmanager
    async def _tight_idle_acquire():
        async with orig_acquire() as conn:
            await conn.execute("SET SESSION idle_in_transaction_session_timeout = '80ms'")
            try:
                yield conn
            finally:
                if not conn.is_closed():
                    await conn.execute("RESET idle_in_transaction_session_timeout")

    monkeypatch.setattr(database, "acquire_driver", _tight_idle_acquire)


async def _verify_corroboration_idle_timeout(database, schema: str, tmp_path: Path, monkeypatch) -> None:
    """Verify corroboration export and compact score rewrite coordinators survive beyond the 80ms timeout."""
    from process import address_corroboration_scoring as scoring

    seen_settings_by_stream: dict[str, list[tuple[str, str]]] = {}
    compact_insert_calls: list[int] = []
    orig_run_export = parallel_io._run_export_job
    orig_insert_chunk = parallel_io._insert_compact_score_chunk

    async def _slow_export(raw_conn, job):
        gather = str(await raw_conn.fetchval("SHOW max_parallel_workers_per_gather"))
        work_mem = str(await raw_conn.fetchval("SHOW work_mem"))
        seen_settings_by_stream.setdefault(job.stream_name, []).append((gather, work_mem))
        await raw_conn.execute("SELECT pg_sleep(0.22)")
        return await orig_run_export(raw_conn, job)

    async def _slow_insert_chunk(*args, **kwargs):
        compact_insert_calls.append(1)
        await asyncio.sleep(0.22)
        return await orig_insert_chunk(*args, **kwargs)

    monkeypatch.setattr(parallel_io, "_run_export_job", _slow_export)
    monkeypatch.setattr(parallel_io, "_insert_compact_score_chunk", _slow_insert_chunk)

    overlay_cfg = scoring.FhirOverlayExportConfig(
        has_dataset_table=False, has_source_table=False, has_overlay_premise_key=False
    )
    manifest = await parallel_io.export_corroboration_inputs_fast(
        database, schema, "stage_idle", _minimal_corroboration_config(is_fresh_stage=True), overlay_cfg, tmp_path
    )
    assert manifest.stage_rows == 30
    assert seen_settings_by_stream["aliases"] == [("4", "256MB")]
    assert seen_settings_by_stream["stage"] and set(seen_settings_by_stream["stage"]) == {("0", "512MB")}

    score_file = tmp_path / "scores_idle.tsv"
    score_file.write_text("loc_1\tbldg_1\t0\t0\t0\t0\t0\tf\t\\N\t-0.5\t38\t1\t{}\n", encoding="utf-8")
    await parallel_io.apply_scores_to_stage_fast(
        database, schema, "stage_idle", (score_file,), expected_rows=1, is_fresh_stage=True
    )
    assert compact_insert_calls and await database.scalar(f"SELECT COUNT(*) FROM {schema}.stage_idle") == 30


async def _verify_alias_and_geo_idle_timeout(database, schema: str, monkeypatch) -> None:
    """Verify ctid alias validation and geo snapshot coordinators survive beyond the 80ms timeout."""
    alias_shard_calls: list[int] = []
    orig_alias_shard = post_stage_fast._run_alias_ctid_shard

    async def _slow_alias_shard(*args, **kwargs):
        alias_shard_calls.append(1)
        await asyncio.sleep(0.22)
        return await orig_alias_shard(*args, **kwargs)

    monkeypatch.setattr(post_stage_fast, "_run_alias_ctid_shard", _slow_alias_shard)
    assert await post_stage_fast._has_validated_alias_ctid(
        native,
        schema,
        "raw_stage",
        is_address_canon_available=False,
        checksum_ranges=[(0, 30), (30, 61)],
        concurrency=2,
        context={},
        run_id=None,
    )
    assert alias_shard_calls

    async with database.transaction():
        await database.status("SET LOCAL idle_in_transaction_session_timeout = '80ms'")
        snap_id = await geo_rewrite._export_validated_snapshot(database)
        assert parallel_io._SNAPSHOT_ID_RE.fullmatch(snap_id)
        await asyncio.sleep(0.22)
        assert await database.scalar("SELECT 1") == 1


@pytest.mark.asyncio
async def test_parallel_coordinators_survive_tight_idle_in_transaction_timeout(monkeypatch, tmp_path: Path):
    """Snapshot and rewrite coordinators disable idle_in_transaction_session_timeout while workers run."""
    database, schema = await _connect_local_db(monkeypatch)
    monkeypatch.delenv("HLTHPRT_ADDRESS_CORROBORATION_ALIAS_PARALLEL_WORKERS", raising=False)
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_APPLY_WORKERS", "2")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_ALIAS_CTID_MIN_PAGES", "1")
    try:
        await _create_unified_stage_copies(database, schema, ("stage_idle",))
        await database.status(f"ALTER TABLE {schema}.stage_idle ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")
        await database.status(f"ALTER TABLE {schema}.stage_idle SET UNLOGGED")
        await database.status(
            f"""
            INSERT INTO {schema}.stage_idle (
                location_key, entity_type, entity_id, npi, address_key, premise_key,
                type, checksum, first_line, city_name, state_code, zip5
            )
            SELECT 'loc_' || i, 'npi', (1000000000 + i)::text, 1000000000 + i,
                   ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid,
                   ('00000000-0000-0000-0001-' || lpad(i::text, 12, '0'))::uuid,
                   'practice', i, repeat('100 Main St ', 120) || i, 'Austin', 'TX', '78701'
              FROM generate_series(1, 30) AS i
            """
        )
        await _seed_alias_integrity_fixtures(database, schema)
        await database.status(
            f"INSERT INTO {schema}.address_archive_v2 VALUES ('00000000-0000-0000-0000-000000009999', 't', NULL)"
        )
        await database.status(
            f"UPDATE {schema}.address_alias_v1 SET revoked_at = NULL "
            "WHERE source_address_key = '00000000-0000-0000-0000-000000000005'"
        )
        await database.status(
            f"UPDATE {schema}.raw_stage SET address_key = '00000000-0000-0000-0000-000000009999' "
            "WHERE address_key = '00000000-0000-0000-0000-000000000005'"
        )
        _install_tight_idle_timeout(database, monkeypatch)
        await _verify_corroboration_idle_timeout(database, schema, tmp_path, monkeypatch)
        await _verify_alias_and_geo_idle_timeout(database, schema, monkeypatch)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL differential parity tests for V14 entity-address Wave 3 Rust streaming engine."""

from __future__ import annotations

import importlib
import importlib.util
import os
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from db.models import EntityAddressEvidence, EntityAddressUnified
from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_rust_aliases as rust_aliases
from process import address_corroboration_scoring as scoring
from process import entity_address_phone_consensus as phone_consensus
from process.addresses.pipeline import (
    coordinates,
    enrichment_sql,
    evidence_fast,
    ingest_phase,
    rust_unified_pipeline,
)
from process.addresses.staging.compaction import compacted_source_record_ids_expr
from process.addresses.staging.materialize_sql import materialize_from_raw_sql
from process.addresses.staging.raw_sql import insert_raw_from_source_sql, prepare_raw_stage_sql
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection

native = importlib.import_module("process.entity_address_unified")


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


def _resolve_wave3_rust_binary() -> Path:
    repo_root = Path(__file__).resolve().parents[1]
    candidates = (
        repo_root / "support" / "ptg2_scanner" / "target" / "debug" / "address_corroboration_score",
        repo_root / "support" / "ptg2_scanner" / "target" / "release" / "address_corroboration_score",
    )
    for path in candidates:
        if path.is_file():
            return path
    found = scoring.resolve_rust_scorer_binary()
    if found is None:
        pytest.skip("address_corroboration_score binary is not built")
    return found


async def _connect_isolated_schema(monkeypatch):
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_wave3_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    return database, schema


async def _create_alias_fixture_tables(raw_conn: Any, schema: str) -> None:
    await _install_v9_canon_functions(raw_conn, schema)
    await raw_conn.execute(
        f"""
        CREATE TABLE {schema}.stage_aliases (
            entity_type text, npi bigint, inferred_npi bigint, address_key uuid, premise_key uuid,
            address_precision text, type text, first_line text, second_line text,
            zip5 text, postal_code text, is_telehealth_only boolean DEFAULT false
        );
        CREATE TABLE {schema}.overlay_aliases (
            npi bigint, address_key uuid, premise_key uuid, first_line text,
            second_line text, postal_code text, is_telehealth_only boolean DEFAULT false
        );
        CREATE TABLE {schema}.mrf_address_evidence (
            npi bigint, address_key uuid, first_line text, second_line text, postal_code text, type text
        );
        CREATE TABLE {schema}.address_archive_v2 (
            address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid
        );
        """
    )


async def _seed_rich_alias_fixture(raw_conn: Any, schema: str) -> None:
    await _create_alias_fixture_tables(raw_conn, schema)
    keys = {
        "ak1": "00000000-0000-4000-8000-000000000001",
        "ak1_old": "00000000-0000-4000-8000-000000000011",
        "ak_cyc1": "00000000-0000-4000-8000-000000000021",
        "ak_cyc2": "00000000-0000-4000-8000-000000000022",
        "ak_dang": "00000000-0000-4000-8000-000000000031",
        "ak_missing": "00000000-0000-4000-8000-000000000039",
        "ak_a": "00000000-0000-4000-8000-000000000041",
        "ak_b": "00000000-0000-4000-8000-000000000042",
        "ak_bad": "00000000-0000-4000-8000-000000000051",
        "ak_conf": "00000000-0000-4000-8000-000000000052",
        "pk1": "00000000-0000-4000-9000-000000000001",
        "pk2": "00000000-0000-4000-9000-000000000002",
    }
    await raw_conn.execute(
        f"""
        INSERT INTO {schema}.address_archive_v2 VALUES
        ('{keys["ak1"]}', '{keys["pk1"]}', NULL),
        ('{keys["ak1_old"]}', '{keys["pk2"]}', '{keys["ak1"]}'),
        ('{keys["ak_cyc1"]}', '{keys["pk1"]}', '{keys["ak_cyc2"]}'),
        ('{keys["ak_cyc2"]}', '{keys["pk1"]}', '{keys["ak_cyc1"]}'),
        ('{keys["ak_dang"]}', '{keys["pk1"]}', '{keys["ak_missing"]}'),
        ('{keys["ak_a"]}', '{keys["pk1"]}', NULL),
        ('{keys["ak_b"]}', '{keys["pk2"]}', NULL),
        ('{keys["ak_bad"]}', '{keys["pk1"]}', NULL),
        ('{keys["ak_conf"]}', '{keys["pk2"]}', NULL);
        INSERT INTO {schema}.stage_aliases VALUES
        ('npi', 1001, NULL, '{keys["ak1"]}', '{keys["pk1"]}', 'street', 'primary',  '100 MAIN ST',      NULL, '78701', '78701', false),
        ('npi', 1001, NULL, '{keys["ak1"]}', '{keys["pk1"]}', 'street', 'practice', '100 BROADWAY AVE', NULL, '78701', '78701', false),
        ('npi', 1002, NULL, '{keys["ak_cyc1"]}', '{keys["pk1"]}', 'street', 'primary',  '200 OAK ST',   NULL, '78702', '78702', false),
        ('npi', 1002, NULL, '{keys["ak_cyc1"]}', '{keys["pk1"]}', 'street', 'practice', '200 PINE RD',  NULL, '78702', '78702', false),
        ('npi', 1003, NULL, '{keys["ak_dang"]}', '{keys["pk1"]}', 'street', 'primary',  '300 ELM ST',   NULL, '78703', '78703', false),
        ('npi', 1003, NULL, '{keys["ak_dang"]}', '{keys["pk1"]}', 'street', 'practice', '300 CEDAR ST', NULL, '78703', '78703', false),
        ('npi', 1004, NULL, '{keys["ak_a"]}', '{keys["pk1"]}', 'street', 'primary',  '400 MAPLE ST',    NULL, '78704', '78704', false),
        ('npi', 1004, NULL, '{keys["ak_a"]}', '{keys["pk1"]}', 'street', 'practice', '400 BIRCH ST',    NULL, '78704', '78704', false),
        ('npi', 1004, NULL, '{keys["ak_b"]}', '{keys["pk2"]}', 'street', 'primary',  '400 MAPLE ST',    NULL, '78704', '78704', false),
        ('npi', 1004, NULL, '{keys["ak_b"]}', '{keys["pk2"]}', 'street', 'practice', '400 WALNUT ST',   NULL, '78704', '78704', false),
        ('npi', 1005, NULL, '{keys["ak_bad"]}', '{keys["pk1"]}', 'street', 'primary',  '500 FIRST ST',  NULL, '78705', '78705', false),
        ('npi', 1005, NULL, '{keys["ak_bad"]}', '{keys["pk1"]}', 'street', 'practice', '500 SECOND ST', NULL, '78705', '78705', false),
        ('npi', 1006, NULL, '{keys["ak1"]}', '{keys["pk1"]}', 'street', 'primary',  '600 THIRD ST',     NULL, '78706', '78706', false),
        ('npi', 1006, NULL, '{keys["ak1"]}', '{keys["pk1"]}', 'street', 'practice', '600 FOURTH ST',    NULL, '78706', '78706', true),
        ('npi', 1006, NULL, '{keys["ak1"]}', '{keys["pk1"]}', 'street', 'practice', 'PO BOX 99',        NULL, '78706', '78706', false);
        INSERT INTO {schema}.overlay_aliases VALUES
        (1001, '{keys["ak1_old"]}', '{keys["pk1"]}', '100 MAIN ST', NULL, '78701', false);
        INSERT INTO {schema}.mrf_address_evidence VALUES
        (1005, '{keys["ak_conf"]}', '500 FIRST ST', NULL, '78705', 'practice');
        """
    )


def _read_alias_tsv(path: Path) -> list[tuple[int, str, str]]:
    return sorted(
        (int(parts[0]), parts[1], parts[2])
        for line in path.read_text(encoding="utf-8").splitlines()
        if (parts := line.split("\t"))
    )


@pytest.mark.asyncio
async def test_rust_office_aliases_exact_differential_parity_vs_sql(monkeypatch, tmp_path: Path):
    """Rust resolve-aliases matches SQL select_aliases bit-for-bit across merge chains, cycles, and conflicts."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        async with database.acquire_driver() as raw_conn:
            await _seed_rich_alias_fixture(raw_conn, schema)
            alias_cfg = office_aliases.AliasSqlConfig(
                overlay_table="overlay_aliases",
                has_overlay_premise_key=True,
                has_mrf_evidence=True,
                archive_table="address_archive_v2",
                has_stage_second_line=True,
                has_overlay_second_line=True,
                has_mrf_second_line=True,
                has_stage_telehealth_only=True,
                has_overlay_telehealth_only=True,
            )
            baseline_sql = scoring.score_aliases_sql(schema, "stage_aliases", config=alias_cfg)
            baseline_rows = sorted(
                (int(rec["npi"]), str(rec["legacy_key"]), str(rec["building_key"]))
                for rec in await raw_conn.fetch(baseline_sql)
            )
            assert baseline_rows == [(1001, "100|MAIN|78701", "100|BROADWAY|78701")]

            out_path = tmp_path / "rust_aliases.tsv"
            async with raw_conn.transaction(isolation="repeatable_read"):
                resolved_count = await rust_aliases.export_and_resolve_office_aliases_rust(
                    raw_conn, schema, "stage_aliases", alias_cfg, "", rust_binary=rust_binary, output_path=out_path
                )
            assert resolved_count == len(baseline_rows)
            assert _read_alias_tsv(out_path) == baseline_rows

            job_out = tmp_path / "job_aliases.tsv"
            job = parallel_io._ExportJob(
                "aliases",
                job_out,
                baseline_sql,
                parallel_workers=4,
                alias_prefilter=parallel_io._AliasPrefilterPlan(
                    schema, "stage_aliases", alias_cfg, "", rust_binary=rust_binary
                ),
            )
            async with raw_conn.transaction(isolation="repeatable_read"):
                assert await parallel_io._run_prefiltered_alias_export(raw_conn, job) == ("aliases", len(baseline_rows))
            assert job_out.read_text(encoding="utf-8") == out_path.read_text(encoding="utf-8")
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _install_unify_canon_and_format_functions(database: Any, schema: str) -> None:
    display_path = (
        Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260815010000_address_formatted_display_v2.py"
    )
    spec = importlib.util.spec_from_file_location("wave3_display_v2", display_path)
    assert spec is not None and spec.loader is not None
    display_v2 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(display_v2)

    async with database.acquire_driver() as raw_conn:
        await _install_v9_canon_functions(raw_conn, schema)
        await raw_conn.execute(
            display_v2._humanize_component_function_sql(
                schema, compound_units=True, subpremise_cleanup=True, ruleset_version=9
            )
        )
        await raw_conn.execute(
            display_v2._formatted_address_function_sql(
                schema, compound_units=True, subpremise_cleanup=True, ruleset_version=9
            )
        )


async def _create_unify_parity_tables(database: Any, schema: str) -> None:
    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        for model, tbl in (
            (EntityAddressUnified, "stage_sql"),
            (EntityAddressUnified, "stage_rust"),
            (EntityAddressEvidence, "ev_sql"),
            (EntityAddressEvidence, "ev_rust"),
        ):
            await conn.run_sync(
                lambda sync_conn, m=model, name=tbl: m.__table__.to_metadata(
                    m.__table__.metadata, schema=schema, name=name
                ).create(sync_conn)
            )
    async with database.acquire_driver() as raw_conn:
        await raw_conn.execute(
            f"""
            CREATE TABLE {schema}.address_archive_v2 (
                address_key uuid PRIMARY KEY, identity_key text, premise_key uuid,
                identity_version smallint NOT NULL DEFAULT 2, precision varchar(32) NOT NULL DEFAULT 'street',
                first_line varchar, second_line varchar, city_name varchar, state_name varchar, postal_code varchar,
                line1_norm text, unit_norm text, city_norm text, state_code varchar(2), zip5 varchar(5),
                country_code varchar(8) DEFAULT 'US', lat numeric(11,8), long numeric(11,8),
                place_id varchar, geo_source varchar, geocode_source varchar, geocode_quality varchar,
                geocoded_at timestamptz, merged_into uuid
            );
            CREATE TABLE {schema}.address_alias_v1 (
                source_address_key uuid PRIMARY KEY, source_identity_key text,
                target_address_key uuid NOT NULL, target_identity_key text,
                alias_kind varchar(64), revoked_at timestamptz
            );
            CREATE TABLE {schema}.address_alias_state_v1 (
                singleton boolean PRIMARY KEY, schema_version smallint NOT NULL,
                active_ruleset_version smallint NOT NULL, generation bigint NOT NULL
            );
            CREATE TABLE {schema}.npi (
                npi bigint PRIMARY KEY, last_update_date date, certification_date date
            );
            INSERT INTO {schema}.address_alias_state_v1 VALUES (true, 2, 1, 9);
            INSERT INTO {schema}.npi VALUES (1001, DATE '2026-08-01', DATE '2026-10-15'), (1002, DATE '2025-03-04', NULL);
            """
        )


@dataclass(frozen=True)
class _SourceRowSpec:
    npi: int
    name: str
    row_type: str
    first_line: str
    city: str
    state: str
    postal: str
    date_added: str
    source_name: str
    record_id: str
    updated_at: str
    second_line: str | None = None
    phone: str | None = None
    fax: str | None = None
    lat: float | None = None
    lon: float | None = None
    is_telehealth: bool | None = False
    aca_plans: str = "ARRAY[]::varchar[]"
    ptg_plans: str = "ARRAY[]::varchar[]"


def _source_row_sql(spec: _SourceRowSpec) -> str:
    sec = f"'{spec.second_line}'::varchar" if spec.second_line is not None else "NULL::varchar"
    tel = f"'{spec.phone}'::varchar" if spec.phone is not None else "NULL::varchar"
    fax_sql = f"'{spec.fax}'::varchar" if spec.fax is not None else "NULL::varchar"
    lat_sql = f"{spec.lat}::numeric" if spec.lat is not None else "NULL::numeric"
    lon_sql = f"{spec.lon}::numeric" if spec.lon is not None else "NULL::numeric"
    th_sql = "NULL::boolean" if spec.is_telehealth is None else f"{str(spec.is_telehealth).lower()}::boolean"
    return (
        f"SELECT 'npi'::varchar AS entity_type, '{spec.npi}'::varchar AS entity_id, {spec.npi}::bigint AS npi, "
        f"NULL::bigint AS inferred_npi, NULL::float8 AS inference_confidence, NULL::varchar AS inference_method, "
        f"'{spec.name}'::varchar AS entity_name, 'individual'::varchar AS entity_subtype, "
        f"'{spec.row_type}'::varchar AS type, "
        f"ARRAY[10]::int[] AS taxonomy_array, ARRAY[0]::int[] AS plans_network_array, "
        f"ARRAY[0]::int[] AS procedures_array, ARRAY[0]::int[] AS medications_array, "
        f"{spec.aca_plans} AS aca_plan_array, ARRAY[]::varchar[] AS aca_network_array, "
        f"{spec.ptg_plans} AS ptg_plan_array, ARRAY[]::varchar[] AS ptg_source_array, "
        f"ARRAY[]::varchar[] AS group_plan_array, NULL::varchar AS base_address_version, "
        f"'{spec.first_line}'::varchar AS first_line, {sec} AS second_line, '{spec.city}'::varchar AS city_name, "
        f"'{spec.state}'::varchar AS state_name, '{spec.postal}'::varchar AS postal_code, 'US'::varchar AS country_code, "
        f"{tel} AS telephone_number, {fax_sql} AS fax_number, {lat_sql} AS lat, {lon_sql} AS long, "
        f"DATE '{spec.date_added}' AS date_added, NULL::varchar AS place_id, "
        f"'{spec.source_name}'::varchar AS address_source, "
        f"'{spec.record_id}'::varchar AS source_record_id, TIMESTAMP '{spec.updated_at}' AS updated_at, "
        f"NULL::uuid AS address_key, {th_sql} AS is_telehealth_only"
    )


async def _install_evidence_alias_match_function(database: Any, schema: str) -> None:
    ev_path = Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260816020000_address_evidence_alias.py"
    spec = importlib.util.spec_from_file_location("wave3_ev_alias", ev_path)
    assert spec is not None and spec.loader is not None
    ev_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ev_mod)
    async with database.acquire_driver() as raw_conn:
        await raw_conn.execute(ev_mod._evidence_match_function_sql(schema, match_ruleset_version=2))


async def _seed_archive_rows(database: Any, schema: str) -> None:
    await _install_unify_canon_and_format_functions(database, schema)
    await database.status(
        f"""
        WITH specs(tag, l1, l2, city, st, zip, lat, lon, idv) AS (VALUES
            ('austin',     '100 MAIN ST',   NULL,    'AUSTIN',   'TX', '78701', 30.26720000::numeric, -97.74310000::numeric, 2),
            ('dallas_old', '200 OAK AVE',   NULL,    'DALLAS',   'TX', '75201', 32.77670000::numeric, -96.79700000::numeric, 1),
            ('dallas_cur', '200 OAK AVE',   'STE 5', 'DALLAS',   'TX', '75201', NULL::numeric,        NULL::numeric,         2),
            ('ny',         '300 BROADWAY',  NULL,    'NEW YORK', 'NY', '10007', 40.71280000::numeric, -74.00600000::numeric, 2),
            ('alias_src',  '700 OLD RD',    NULL,    'AUSTIN',   'TX', '78701', NULL::numeric,        NULL::numeric,         2)
        )
        INSERT INTO {schema}.address_archive_v2 (
            address_key, identity_key, premise_key, identity_version, precision,
            first_line, second_line, city_name, state_name, postal_code,
            line1_norm, unit_norm, city_norm, state_code, zip5, country_code, lat, long, place_id
        )
        SELECT
            {schema}.addr_key_v1(l1, l2, city, st, zip, 'US'),
            {schema}.addr_identity_key_v1(l1, l2, city, st, zip, 'US'),
            {schema}.addr_premise_key_v1(l1, l2, city, st, zip, 'US'),
            idv::smallint, 'street',
            l1, l2, city, st, zip,
            {schema}.addr_street_norm_v1(l1, l2),
            COALESCE({schema}.addr_unit_norm_v1(l1, l2), ''),
            lower(regexp_replace(city, '[^A-Za-z0-9]', '', 'g')), st, zip, 'US', lat, lon, 'place_' || tag
        FROM specs;
        """
    )


_DEFAULT_NPPES_SPECS = (
    _SourceRowSpec(
        npi=1001,
        name="Dr Alice Smith",
        row_type="primary",
        first_line="100 MAIN ST",
        city="Austin",
        state="TX",
        postal="78701",
        fax="512-555-9999",
        lat=0.0,
        lon=0.0,
        date_added="2025-01-15",
        source_name="nppes",
        record_id="nppes:1001:primary",
        updated_at="2026-12-15 10:00:00",
        is_telehealth=False,
    ),
    _SourceRowSpec(
        npi=1002,
        name="Dr Bob Jones",
        row_type="primary",
        first_line="200 OAK AVE",
        second_line="STE 5",
        city="Dallas",
        state="TX",
        postal="75201",
        phone="214-555-1234",
        date_added="2024-06-01",
        source_name="nppes",
        record_id="nppes:1002:primary",
        updated_at="2026-11-01 08:00:00",
        is_telehealth=None,
    ),
    _SourceRowSpec(
        npi=1003,
        name="Dr Carol Virtual",
        row_type="practice",
        first_line="300 BROADWAY",
        city="New York",
        state="NY",
        postal="10007",
        phone="212-555-3333",
        date_added="2026-01-01",
        source_name="provider_directory_fhir",
        record_id="provider_directory_fhir:payerA:1003",
        updated_at="2026-12-20 12:00:00",
        is_telehealth=True,
    ),
)

_DEFAULT_FHIR_SPEC = _SourceRowSpec(
    npi=1001,
    name="Dr Alice Smith",
    row_type="practice",
    first_line="100 MAIN ST",
    city="Austin",
    state="TX",
    postal="78701",
    phone="512-555-4321 ext 22",
    date_added="2026-02-01",
    source_name="provider_directory_fhir",
    record_id="provider_directory_fhir:src1:payer1:r1",
    updated_at="2026-12-20 11:00:00",
    is_telehealth=False,
    aca_plans="ARRAY['P1']::varchar[]",
)


def _default_unify_source_selects() -> list[str]:
    return [
        " UNION ALL ".join(_source_row_sql(spec) for spec in _DEFAULT_NPPES_SPECS),
        _source_row_sql(_DEFAULT_FHIR_SPEC),
    ]


async def _run_sql_baseline_pipeline(
    database: Any,
    schema: str,
    selects: list[str],
    *,
    capture_corrob_tsv: Path | None = None,
    populate_evidence: bool = False,
    compact_ids: bool = False,
) -> None:
    await database.status(prepare_raw_stage_sql(schema, "raw_sql", unlogged=True))
    for select_sql in selects:
        await database.status(insert_raw_from_source_sql(schema, "raw_sql", select_sql))
    await database.status(
        enrichment_sql.enrich_raw_stage_sql(
            schema, "raw_sql", archive_available=True, is_address_canon_available=True, has_evidence_alias_match=False
        )
    )
    await database.status(
        materialize_from_raw_sql(
            schema, "stage_sql", "raw_sql", is_address_canon_available=True, inline_source_evidence=True
        )
    )
    if capture_corrob_tsv is not None:
        corrob_sql = scoring.copy_stage_export_sql(
            schema,
            "stage_sql",
            has_entity_subtype_column=True,
            has_second_line_column=True,
            has_npi_registry_dates=True,
            has_telehealth_only_column=True,
        )
        async with database.acquire_driver() as raw_conn:
            await raw_conn.copy_from_query(corrob_sql, output=str(capture_corrob_tsv), format="text")
    await phone_consensus.reconcile_stage_cross_role_phones(
        native, schema, "stage_sql", raw_table="raw_sql", context={}
    )
    if populate_evidence:
        plan = evidence_fast.ParallelEvidencePlan(schema, "ev_sql", "raw_sql", "20270101", "node-w3", shard_count=1)
        await database.status(evidence_fast.evidence_shard_insert_sql(plan, bucket=0, base_offset=0))
    await database.status(coordinates.backfill_archive_coordinates_sql(schema, "stage_sql"))
    await coordinates.inherit_archive_coordinates(schema, "stage_sql")
    await database.status(coordinates.backfill_same_provider_address_fields_sql(schema, "stage_sql"))
    await database.status(coordinates.clear_invalid_coordinates_sql(schema, "stage_sql"))
    if compact_ids:
        await database.status(
            f"UPDATE {schema}.stage_sql SET source_record_ids = {compacted_source_record_ids_expr()};"
        )


def _make_unify_state(schema: str, selects: list[str], *, has_npi: bool = True) -> Any:
    ev_stage_cls = SimpleNamespace(
        __tablename__="ev_rust",
        __main_table__=EntityAddressEvidence.__main_table__,
        __my_additional_indexes__=[],
    )
    return SimpleNamespace(
        db_schema=schema,
        stage_table="stage_rust",
        raw_table="raw_should_not_exist",
        source_selects=selects,
        available_relation_map={"address_archive_v2": True, "npi": has_npi},
        is_address_canon_available=True,
        include_inline_source_evidence=True,
        should_aggregate_source_record_ids=True,
        import_date="20270101",
        serving_only_refresh=False,
        test_mode=False,
        partial_source_refresh=False,
        should_reuse_raw_stage=False,
        should_reuse_stage=False,
        should_keep_raw_stage=False,
        is_bounded_run=False,
        support_stage_class_map={EntityAddressEvidence: ev_stage_cls},
        context={"address_alias_generation": 9},
        run_id=None,
    )


async def _fetch_stage_json_rows(database: Any, schema: str, table: str) -> list[dict[str, Any]]:
    cols = ", ".join(rust_unified_pipeline.STAGE_COPY_COLUMNS)
    return await database.scalar(
        f"SELECT jsonb_agg(to_jsonb(rec) ORDER BY rec.location_key) FROM (SELECT {cols} FROM {schema}.{table}) rec"
    )


async def _assert_evidence_exact_parity(database: Any, schema: str) -> None:
    data_cols = ", ".join(col for col in rust_unified_pipeline.EVIDENCE_COPY_COLUMNS if col != "evidence_id")
    sql_ev = await database.scalar(
        f"SELECT jsonb_agg(to_jsonb(rec) ORDER BY rec.location_key, rec.source_id, rec.source_record_key) "
        f"FROM (SELECT {data_cols} FROM {schema}.ev_sql) rec"
    )
    rust_ev = await database.scalar(
        f"SELECT jsonb_agg(to_jsonb(rec) ORDER BY rec.location_key, rec.source_id, rec.source_record_key) "
        f"FROM (SELECT {data_cols} FROM {schema}.ev_rust) rec"
    )
    assert rust_ev == sql_ev
    rust_ids = await database.scalar(f"SELECT ARRAY_AGG(evidence_id ORDER BY evidence_id) FROM {schema}.ev_rust")
    assert rust_ids == list(range(1, len(sql_ev) + 1))


@pytest.mark.asyncio
async def test_rust_streaming_unified_materializer_exact_postgres_parity(monkeypatch, tmp_path: Path):
    """Rust unify matches SQL stage (62 cols), evidence (26 cols), corrob_stage (16 cols), and fallback."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "false")
    monkeypatch.setenv("HLTHPRT_IMPORT_NODE_ID", "node-w3")
    try:
        await _create_unify_parity_tables(database, schema)
        await _seed_archive_rows(database, schema)
        selects = _default_unify_source_selects()
        sql_corrob_tsv = tmp_path / "sql_corrob.tsv"
        await _run_sql_baseline_pipeline(
            database, schema, selects, capture_corrob_tsv=sql_corrob_tsv, populate_evidence=True
        )
        state = _make_unify_state(schema, selects, has_npi=True)
        assert await rust_unified_pipeline.has_materialized_via_rust_streaming(state) is True
        assert state.raw_table is None
        ev_handle = state.context.pop("rust_unified_evidence_handle", None)
        assert ev_handle is not None and await ev_handle.task == 4

        corrob_paths = state.context["rust_unified_corrob_stage_paths"]
        rust_corrob_lines = sorted(
            line for shard_path in corrob_paths for line in shard_path.read_text(encoding="utf-8").splitlines()
        )
        sql_corrob_lines = sorted(sql_corrob_tsv.read_text(encoding="utf-8").splitlines())
        assert rust_corrob_lines == sql_corrob_lines
        rust_unified_pipeline.cleanup_rust_unified_artifacts(state.context)

        sql_stage = await _fetch_stage_json_rows(database, schema, "stage_sql")
        rust_stage = await _fetch_stage_json_rows(database, schema, "stage_rust")
        assert rust_stage == sql_stage
        await _assert_evidence_exact_parity(database, schema)
        assert state.context["archive_coordinate_inherited_rows"] == 1

        unicode_entity = _make_unify_state(schema, [selects[0].replace("'1001'::varchar", "'1001\u00e9'::varchar")])
        assert await rust_unified_pipeline.has_materialized_via_rust_streaming(unicode_entity) is True
        ev_unicode = unicode_entity.context.pop("rust_unified_evidence_handle", None)
        if ev_unicode is not None:
            await ev_unicode.task
        rust_unified_pipeline.cleanup_rust_unified_artifacts(unicode_entity.context)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_rust_streaming_alias_redirect_and_integrity_violation(monkeypatch):
    """Rust unify matches active address_alias_v1 redirect parity and raises on alias integrity errors."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "false")
    try:
        await _create_unify_parity_tables(database, schema)
        await _seed_archive_rows(database, schema)
        await database.status(
            f"""
            INSERT INTO {schema}.address_alias_v1 (
                source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind
            )
            SELECT src.address_key, src.identity_key, dst.address_key, dst.identity_key, 'street_synonym'
              FROM {schema}.address_archive_v2 src
              JOIN {schema}.address_archive_v2 dst ON dst.place_id = 'place_austin'
             WHERE src.place_id = 'place_alias_src';
            """
        )
        selects = [
            _source_row_sql(
                _SourceRowSpec(
                    npi=1001,
                    name="Dr Alias Redirect",
                    row_type="primary",
                    first_line="700 OLD RD",
                    city="Austin",
                    state="TX",
                    postal="78701",
                    phone="512-555-7777",
                    date_added="2026-01-10",
                    source_name="nppes",
                    record_id="nppes:1001:alias",
                    updated_at="2026-12-10 09:00:00",
                    is_telehealth=False,
                )
            )
        ]
        await _run_sql_baseline_pipeline(database, schema, selects)
        state = _make_unify_state(schema, selects, has_npi=False)
        assert await rust_unified_pipeline.has_materialized_via_rust_streaming(state) is True
        await state.context.pop("rust_unified_evidence_handle").task
        rust_unified_pipeline.cleanup_rust_unified_artifacts(state.context)
        assert await _fetch_stage_json_rows(database, schema, "stage_rust") == await _fetch_stage_json_rows(
            database, schema, "stage_sql"
        )

        # Corrupt source_identity_key -> Rust unify must raise address alias integrity violation.
        await database.status(f"UPDATE {schema}.address_alias_v1 SET source_identity_key = 'corrupted_identity';")
        bad_state = _make_unify_state(schema, selects, has_npi=False)
        with pytest.raises(RuntimeError, match="Address alias integrity violation \\(source_identity_mismatch\\)"):
            await rust_unified_pipeline.has_materialized_via_rust_streaming(bad_state)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


_CONSENSUS_FAX_SWAP_SPECS = (
    _SourceRowSpec(
        npi=2001,
        name="Dr Phone Consensus",
        row_type="primary",
        first_line="100 MAIN ST",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-9999",
        date_added="2025-01-01",
        source_name="nppes",
        record_id="nppes:2001:primary",
        updated_at="2026-12-01 10:00:00",
        is_telehealth=False,
    ),
    _SourceRowSpec(
        npi=2001,
        name="Dr Phone Consensus",
        row_type="practice",
        first_line="100 MAIN ST",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-2222",
        fax="512-555-9999",
        date_added="2026-01-01",
        source_name="provider_directory_fhir",
        record_id="provider_directory_fhir:s1:payerA:2001",
        updated_at="2026-12-10 10:00:00",
        is_telehealth=False,
    ),
    _SourceRowSpec(
        npi=2001,
        name="Dr Phone Consensus",
        row_type="practice",
        first_line="100 MAIN ST",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-2222",
        fax="512-555-9999",
        date_added="2026-01-02",
        source_name="provider_directory_fhir",
        record_id="provider_directory_fhir:s2:payerB:2001",
        updated_at="2026-12-11 10:00:00",
        is_telehealth=False,
    ),
    _SourceRowSpec(
        npi=2001,
        name="Dr Phone Consensus",
        row_type="practice",
        first_line="100 MAIN ST",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-1111",
        date_added="2026-01-03",
        source_name="nppes",
        record_id="nppes:2001:practice",
        updated_at="2026-12-12 10:00:00",
        is_telehealth=False,
    ),
)


def _consensus_and_fax_swap_selects() -> list[str]:
    return [" UNION ALL ".join(_source_row_sql(spec) for spec in _CONSENSUS_FAX_SWAP_SPECS)]


@pytest.mark.asyncio
async def test_rust_streaming_phone_consensus_and_record_id_compaction(monkeypatch):
    """Rust unify matches within-role consensus, cross-role fax-swap overwrite, and record-ID compaction."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "true")
    try:
        await _create_unify_parity_tables(database, schema)
        await _seed_archive_rows(database, schema)
        selects = _consensus_and_fax_swap_selects()
        await _run_sql_baseline_pipeline(database, schema, selects, compact_ids=True)
        state = _make_unify_state(schema, selects, has_npi=False)
        assert await rust_unified_pipeline.has_materialized_via_rust_streaming(state) is True
        await state.context.pop("rust_unified_evidence_handle").task
        rust_unified_pipeline.cleanup_rust_unified_artifacts(state.context)

        sql_rows = await _fetch_stage_json_rows(database, schema, "stage_sql")
        rust_rows = await _fetch_stage_json_rows(database, schema, "stage_rust")
        assert rust_rows == sql_rows
        assert state.context["hot_row_source_record_ids_compacted"] is True
        by_type = {rec["type"]: rec for rec in rust_rows}
        assert by_type["practice"]["phone_number"] == "5125552222"
        assert by_type["primary"]["phone_number"] == "5125552222"
        assert by_type["primary"]["source_record_ids"] == [
            "provider_directory_fhir:s1:payerA:2001",
            "provider_directory_fhir:s2:payerB:2001",
        ]
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


def test_ingest_phase_hooks_rust_streaming_pipeline():
    """Confirm ingest_phase imports and references has_materialized_via_rust_streaming."""
    assert hasattr(ingest_phase, "has_materialized_via_rust_streaming")


@pytest.mark.asyncio
async def test_capability_probe_and_corrob_shard_cleanup_preserves_evidence(tmp_path: Path):
    """Capabilities probe distinguishes new vs legacy binaries, and corrob cleanup preserves evidence files."""
    from process import address_corroboration_rust_runner as rust_runner

    rust_binary = _resolve_wave3_rust_binary()
    caps = await rust_runner.probe_rust_scorer_capabilities(rust_binary)
    assert {"resolve-aliases", "unify", "unify-v2"} <= caps

    legacy_bin = tmp_path / "legacy_scorer"
    legacy_bin.write_text("#!/bin/sh\nexit 2\n", encoding="utf-8")
    legacy_bin.chmod(0o755)
    assert await rust_runner.probe_rust_scorer_capabilities(legacy_bin) == frozenset()

    parent_dir = tmp_path / "unify_parent"
    corrob_dir = parent_dir / "corrob_stage_out"
    evidence_dir = parent_dir / "evidence_out"
    corrob_dir.mkdir(parents=True)
    evidence_dir.mkdir(parents=True)
    ev_file = evidence_dir / "evidence_000.tsv"
    ev_file.write_text("row1\n", encoding="utf-8")
    corrob_file = corrob_dir / "corrob_stage_000.tsv"
    corrob_file.write_text("c1\n", encoding="utf-8")
    ctx: dict[str, Any] = {
        "rust_unified_parent_dir": str(parent_dir),
        "rust_unified_corrob_dir": str(corrob_dir),
        "rust_unified_corrob_stage_paths": (corrob_file,),
        "rust_unified_corrob_stage_rows": 1,
    }
    rust_unified_pipeline.cleanup_rust_unified_corrob_shards(ctx)
    assert not corrob_dir.exists()
    assert ev_file.exists() and parent_dir.exists()
    assert "rust_unified_parent_dir" in ctx
    rust_unified_pipeline.cleanup_rust_unified_artifacts(ctx)
    assert not parent_dir.exists()


async def _seed_unicode_archive_and_aliases(database, schema: str) -> None:
    """Seed Unicode archive rows and evidence-gated alias pairs into an isolated test schema."""
    await _create_unify_parity_tables(database, schema)
    await _seed_archive_rows(database, schema)
    await _install_evidence_alias_match_function(database, schema)
    await database.status(
        f"""
        WITH extra(tag, l1, l2, city, st, zip, lat, lon) AS (VALUES
            ('ev_src',   '1160 E 3900 S G200',          NULL,      'SALT LAKE CITY', 'UT', '84124', NULL::numeric, NULL::numeric),
            ('ev_tgt',   '1160 E 3900 S',               'STE G200','SALT LAKE CITY', 'UT', '84124', 40.68690000::numeric, -111.85800000::numeric),
            ('ev_rej_s', '100 Main St 1 & 2',           NULL,      'AUSTIN',         'TX', '78701', NULL::numeric, NULL::numeric),
            ('ev_rej_t', '100 Main St',                 'STE 12',  'AUSTIN',         'TX', '78701', 30.26800000::numeric, -97.74400000::numeric),
            ('canada',   '1055 North La Ca\u00f1ada Drive', '129', 'GREEN VALLEY',   'AZ', '85614', 31.85420000::numeric, -110.99370000::numeric),
            ('san_ant',  '1310 McCullough Ave',         NULL,      'SAN\u00a0ANTONIO','TX','78212', 29.43910000::numeric, -98.49360000::numeric)
        )
        INSERT INTO {schema}.address_archive_v2 (
            address_key, identity_key, premise_key, identity_version, precision,
            first_line, second_line, city_name, state_name, postal_code,
            line1_norm, unit_norm, city_norm, state_code, zip5, country_code, lat, long, place_id
        )
        SELECT
            {schema}.addr_key_v1(l1, l2, city, st, zip, 'US'),
            {schema}.addr_identity_key_v1(l1, l2, city, st, zip, 'US'),
            {schema}.addr_premise_key_v1(l1, l2, city, st, zip, 'US'),
            2::smallint, 'street',
            l1, l2, city, st, zip,
            {schema}.addr_street_norm_v1(l1, l2),
            COALESCE({schema}.addr_unit_norm_v1(l1, l2), ''),
            lower(regexp_replace(city, '[^A-Za-z0-9]', '', 'g')), st, zip, 'US', lat, lon, 'place_' || tag
        FROM extra;
        """
    )
    await database.status(
        f"""
        INSERT INTO {schema}.address_alias_v1 (
            source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind
        )
        SELECT s.address_key, s.identity_key, t.address_key, t.identity_key, 'evidence_gated_address_match_v1'
          FROM {schema}.address_archive_v2 s
          JOIN {schema}.address_archive_v2 t
            ON (s.place_id = 'place_ev_src' AND t.place_id = 'place_ev_tgt')
            OR (s.place_id = 'place_ev_rej_s' AND t.place_id = 'place_ev_rej_t');
        """
    )


_UNICODE_SOURCE_SPECS = (
    _SourceRowSpec(
        npi=3001,
        name="Dr Utah Evidence Match",
        row_type="primary",
        first_line="1160 E 3900 S G200",
        city="Salt Lake City",
        state="UT",
        postal="84124",
        phone="385327\u20133936\ufeff",
        date_added="2026-01-05",
        source_name="nppes",
        record_id="nppes:3001:primary",
        updated_at="2026-12-10 08:00:00",
    ),
    _SourceRowSpec(
        npi=3002,
        name="Dr Rejected Evidence Match",
        row_type="primary",
        first_line="100 Main St 1 & 2",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-8888",
        date_added="2026-01-06",
        source_name="provider_directory_fhir",
        record_id="provider_directory_fhir:p1:3002",
        updated_at="2026-12-11 08:00:00",
    ),
    _SourceRowSpec(
        npi=3003,
        name="Dr La Canada",
        row_type="primary",
        first_line="1055 North La Ca\u00f1ada Drive",
        second_line="129",
        city="Green Valley",
        state="AZ",
        postal="85614",
        phone="520-648-1537",
        date_added="2026-01-07",
        source_name="nppes",
        record_id="nppes:3003:primary",
        updated_at="2026-12-12 08:00:00",
    ),
    _SourceRowSpec(
        npi=3004,
        name="Dr San Antonio",
        row_type="primary",
        first_line="1310 McCullough Ave",
        city="SAN\u00a0ANTONIO",
        state="TX",
        postal="78212",
        phone="210-358-4000",
        date_added="2026-01-08",
        source_name="nppes",
        record_id="nppes:3004:primary",
        updated_at="2026-12-13 08:00:00",
    ),
)


def _build_unicode_source_selects() -> list[str]:
    """Build SQL source selects covering Unicode text, non-ASCII phones, and evidence aliases."""
    return [" UNION ALL ".join(_source_row_sql(spec) for spec in _UNICODE_SOURCE_SPECS)]


async def _run_sql_evidence_baseline(database, schema: str, selects: list[str]) -> None:
    """Materialize the reference SQL stage table with evidence-gated alias matching enabled."""
    await database.status(prepare_raw_stage_sql(schema, "raw_sql", unlogged=True))
    for select_sql in selects:
        await database.status(insert_raw_from_source_sql(schema, "raw_sql", select_sql))
    await database.status(
        enrichment_sql.enrich_raw_stage_sql(
            schema, "raw_sql", archive_available=True, is_address_canon_available=True, has_evidence_alias_match=True
        )
    )
    await database.status(
        materialize_from_raw_sql(
            schema, "stage_sql", "raw_sql", is_address_canon_available=True, inline_source_evidence=True
        )
    )
    await database.status(coordinates.backfill_archive_coordinates_sql(schema, "stage_sql"))
    await database.status(coordinates.backfill_same_provider_address_fields_sql(schema, "stage_sql"))
    await database.status(coordinates.clear_invalid_coordinates_sql(schema, "stage_sql"))


async def _assert_cross_entity_backfill(database, schema: str) -> None:
    """Verify cross-entity same-provider backfill narrows groups to non-npi rows and copies phone."""
    from process import entity_address_post_stage_fast as post_stage_fast

    await database.status(
        f"""
        INSERT INTO {schema}.stage_rust (
            entity_type, entity_id, npi, location_key, row_origin, archive_identity_version,
            address_precision, source_mask, address_source_mask, source_count, independent_source_count,
            multi_source_confirmed, location_confidence_id, address_sources, source_record_ids,
            aca_plan_array, aca_network_array, ptg_plan_array, ptg_source_array, group_plan_array,
            checksum, type, taxonomy_array, plans_network_array, procedures_array, medications_array,
            first_line, city_name, state_name, postal_code, country_code, address_key, is_telehealth_only
        )
        SELECT
            'facility_anchor', 'fa_3001', 3001, 'fa_loc_3001', 'base', 'v2',
            'street', 32, 32, 1, 1, false, 1, ARRAY['facility_anchor:h']::varchar[], ARRAY[]::varchar[],
            ARRAY[]::varchar[], ARRAY[]::varchar[], ARRAY[]::varchar[], ARRAY[]::varchar[], ARRAY[]::varchar[],
            0, 'site', ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[], ARRAY[0]::int[],
            first_line, city_name, state_name, postal_code, country_code, address_key, false
          FROM {schema}.stage_rust WHERE npi = 3001;
        """
    )
    updated = await post_stage_fast.run_same_provider_backfill_fast(
        native,
        schema,
        "stage_rust",
        coordinates.backfill_same_provider_address_fields_sql(schema, "stage_rust"),
        cross_entity_only=True,
    )
    assert updated == 1
    fa_phone = await database.scalar(f"SELECT phone_number FROM {schema}.stage_rust WHERE location_key = 'fa_loc_3001'")
    assert fa_phone == "3853273936"


async def _insert_gap_archive_rows(database, db_schema: str, gaps_ref: str) -> None:
    """Insert missing archive rows discovered in the Rust exit-43 gaps table."""
    await database.status(
        f"""
        INSERT INTO {db_schema}.address_archive_v2 (
            address_key, identity_key, premise_key, identity_version, precision,
            first_line, second_line, city_name, state_name, postal_code,
            line1_norm, unit_norm, city_norm, state_code, zip5, country_code, lat, long, place_id
        )
        SELECT
            {db_schema}.addr_key_v1(first_line, second_line, city_name, state_name, postal_code, country_code),
            {db_schema}.addr_identity_key_v1(first_line, second_line, city_name, state_name, postal_code, country_code),
            {db_schema}.addr_premise_key_v1(first_line, second_line, city_name, state_name, postal_code, country_code),
            2::smallint, 'street', first_line, second_line, city_name, state_name, postal_code,
            {db_schema}.addr_street_norm_v1(first_line, second_line),
            COALESCE({db_schema}.addr_unit_norm_v1(first_line, second_line), ''),
            lower(regexp_replace(city_name, '[^A-Za-z0-9]', '', 'g')), state_name, left(postal_code, 5),
            country_code, 30.30000000::numeric, -97.70000000::numeric, 'place_filled_gap'
          FROM {gaps_ref};
        """
    )


async def _assert_gap_fill_retry(monkeypatch, database, schema: str) -> None:
    """Verify missing computed archive keys trigger exit-43 gap fill, archive re-export, and retry."""
    gap_calls: list[str] = []

    async def _fake_fill(sql, db_schema, gaps_ref, _take_scratch, *, phase_options):
        del sql, _take_scratch, phase_options
        gap_rows = await database.all(
            f"SELECT address_source, first_line, city_name, state_name, postal_code, is_missing FROM {gaps_ref}"
        )
        gap_calls.append(str(gap_rows))
        await _insert_gap_archive_rows(database, db_schema, gaps_ref)
        return {
            "missing": {"nppes": 1},
            "inserted": {"nppes": 1},
            "coordinates_copied": 0,
            "still_missing": {},
            "failed_sources": [],
            "sql_keyed_sources": [],
        }

    monkeypatch.setattr(rust_unified_pipeline.archive_fill, "_fill", _fake_fill)
    gap_spec = _SourceRowSpec(
        npi=3099,
        name="Dr Brand New",
        row_type="primary",
        first_line="999 BRAND NEW BLVD",
        city="Austin",
        state="TX",
        postal="78701",
        phone="512-555-0001",
        date_added="2026-02-01",
        source_name="nppes",
        record_id="nppes:3099:primary",
        updated_at="2026-12-15 09:00:00",
    )
    gap_state = _make_unify_state(schema, [_source_row_sql(gap_spec)], has_npi=False)
    assert await rust_unified_pipeline.has_materialized_via_rust_streaming(gap_state) is True
    await gap_state.context.pop("rust_unified_evidence_handle").task
    rust_unified_pipeline.cleanup_rust_unified_artifacts(gap_state.context)
    assert len(gap_calls) == 1
    assert gap_state.context["address_archive_fill"]["inserted"] == {"nppes": 1}
    assert await database.scalar(f"SELECT place_id FROM {schema}.stage_rust WHERE npi = 3099") == "place_filled_gap"


@pytest.mark.asyncio
async def test_rust_streaming_unicode_evidence_aliases_and_computed_key_parity(monkeypatch):
    """Rust unify handles Unicode addresses/phones, evidence-gated aliases, prefer-computed-key, and FHIR-only IDs."""
    from process.addresses.runtime import fallback_summary_counts

    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", "false")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SOURCE_RECORD_IDS", "false")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "true")
    try:
        await _seed_unicode_archive_and_aliases(database, schema)
        selects = _build_unicode_source_selects()
        await _run_sql_evidence_baseline(database, schema, selects)
        state = _make_unify_state(schema, selects, has_npi=False)
        state.should_aggregate_source_record_ids = False
        assert await rust_unified_pipeline.has_materialized_via_rust_streaming(state) is True
        await state.context.pop("rust_unified_evidence_handle").task
        rust_unified_pipeline.cleanup_rust_unified_artifacts(state.context)

        sql_rows = await _fetch_stage_json_rows(database, schema, "stage_sql")
        rust_rows = await _fetch_stage_json_rows(database, schema, "stage_rust")
        assert rust_rows == sql_rows
        assert state.context["rust_unified_unformatted_rows"] == 1
        assert "hot_row_source_record_ids_compacted" not in state.context
        assert fallback_summary_counts(state.context) == {
            "staged_rows": 4,
            "npi_rows": 0,
            "inferred_rows": 0,
            "multi_source_rows": 0,
        }
        by_npi = {rec["npi"]: rec for rec in rust_rows}
        assert by_npi[3001]["place_id"] == "place_ev_tgt"
        assert by_npi[3001]["phone_number"] == "3853273936"
        assert by_npi[3001]["source_record_ids"] == []
        assert by_npi[3002]["place_id"] == "place_ev_rej_s"
        assert by_npi[3002]["source_record_ids"] == ["provider_directory_fhir:p1:3002"]
        assert by_npi[3003]["formatted_address_source"] == "canonical_v2"
        assert "Ca\u00f1ada" in str(by_npi[3003]["formatted_address"])
        await _assert_cross_entity_backfill(database, schema)
        await _assert_gap_fill_retry(monkeypatch, database, schema)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for telehealth-only location modality migration, SQL, and scoring."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from process import address_corroboration_phase as corroboration_phase
from process import address_corroboration_scoring as corroboration_scoring
from process import address_corroboration_v8_sql as corroboration_v8_sql
from process import network_geo_search_office, provider_geo_search
from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_collapse as overlay_collapse
from process.telehealth_location_modality import (
    is_telehealth_only_location,
    location_telehealth_only_sql,
    modality_blind_telehealth_sql,
    stage_telehealth_vote_sql,
)

_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20261231030000_telehealth_only_location_modality.py"
)


_EXPLICIT_DSN_ENV_VARS: tuple[str, ...] = (
    "NETWORK_REGISTRY_TEST_DSN",
    "HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN",
    "TEST_DATABASE_URL",
)
_DEFAULT_LOCAL_DSN = "postgresql://postgres@127.0.0.1:5432/healthporta"


def _configured_postgres_dsn() -> tuple[str, bool]:
    for env_var in _EXPLICIT_DSN_ENV_VARS:
        configured = (os.getenv(env_var) or "").strip()
        if configured:
            return configured, True
    return _DEFAULT_LOCAL_DSN, False


def _asyncpg_connect_dsn(dsn: str) -> str:
    if dsn.startswith("postgresql+asyncpg://"):
        return "postgresql://" + dsn[len("postgresql+asyncpg://") :]
    return dsn


async def _connect_or_skip() -> asyncpg.Connection:
    dsn, is_configured = _configured_postgres_dsn()
    error_kind: str | None = None
    try:
        return await asyncpg.connect(_asyncpg_connect_dsn(dsn))
    except Exception as exc:
        error_kind = type(exc).__name__
    if is_configured:
        pytest.fail(f"Configured PostgreSQL integration database failed to connect ({error_kind})")
    pytest.skip(f"Optional local PostgreSQL unavailable ({error_kind})")


def _create_sanitized_async_engine():
    dsn, _ = _configured_postgres_dsn()
    async_dsn = dsn
    if async_dsn.startswith("postgres://"):
        async_dsn = "postgresql+asyncpg://" + async_dsn[len("postgres://") :]
    elif async_dsn.startswith("postgresql://"):
        async_dsn = "postgresql+asyncpg://" + async_dsn[len("postgresql://") :]
    error_kind: str | None = None
    try:
        return create_async_engine(async_dsn)
    except Exception as exc:
        error_kind = type(exc).__name__
    pytest.fail(f"Configured PostgreSQL integration DSN is invalid ({error_kind})")


def _load_migration_module():
    spec = importlib.util.spec_from_file_location("telehealth_modality_migration", _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def _run_alembic_op(engine, schema_name: str, action_name: str) -> None:
    migration_mod = _load_migration_module()
    async with engine.connect() as conn:
        await conn.execute(text(f'SET search_path TO "{schema_name}", public'))
        await conn.commit()

        def _exec(sync_conn):
            ctx = MigrationContext.configure(sync_conn)
            with Operations.context(ctx):
                getattr(migration_mod, action_name)()

        await conn.run_sync(_exec)
        await conn.commit()


@pytest.mark.asyncio
async def test_migration_adds_and_drops_telehealth_column_with_old_table_guard(monkeypatch):
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_mig_{uuid4().hex[:10]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.setenv("DB_SCHEMA", schema_name)
    engine = _create_sanitized_async_engine()
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(f'CREATE TABLE "{schema_name}".provider_directory_address_overlay (id integer PRIMARY KEY)')
        await conn.execute(f'CREATE TABLE "{schema_name}".entity_address_unified (id integer PRIMARY KEY)')
        # First pass: entity_address_unified_old does NOT exist; guard must skip cleanly.
        await _run_alembic_op(engine, schema_name, "upgrade")
        for tbl_name in ("provider_directory_address_overlay", "entity_address_unified"):
            col_meta = await conn.fetchrow(
                """
                SELECT is_nullable, column_default
                  FROM information_schema.columns
                 WHERE table_schema = $1 AND table_name = $2 AND column_name = 'is_telehealth_only'
                """,
                schema_name,
                tbl_name,
            )
            assert col_meta is not None
            assert col_meta["is_nullable"] == "NO"
            assert "false" in str(col_meta["column_default"]).lower()

        # Second pass: create entity_address_unified_old and re-run idempotent upgrade + downgrade.
        await conn.execute(f'CREATE TABLE "{schema_name}".entity_address_unified_old (id integer PRIMARY KEY)')
        await _run_alembic_op(engine, schema_name, "upgrade")
        old_col = await conn.fetchval(
            """
            SELECT column_name FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = 'entity_address_unified_old'
               AND column_name = 'is_telehealth_only'
            """,
            schema_name,
        )
        assert old_col == "is_telehealth_only"

        await _run_alembic_op(engine, schema_name, "downgrade")
        remaining = await conn.fetchval(
            """
            SELECT COUNT(*) FROM information_schema.columns
             WHERE table_schema = $1 AND column_name = 'is_telehealth_only'
            """,
            schema_name,
        )
        assert remaining == 0
    finally:
        await engine.dispose()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_migration_adoption_skips_missing_unified_table(monkeypatch):
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_adp_{uuid4().hex[:10]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.setenv("DB_SCHEMA", schema_name)
    engine = _create_sanitized_async_engine()
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(f'CREATE TABLE "{schema_name}".provider_directory_address_overlay (id integer PRIMARY KEY)')
        await _run_alembic_op(engine, schema_name, "upgrade")
        overlay_col = await conn.fetchval(
            """
            SELECT column_name FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = 'provider_directory_address_overlay'
               AND column_name = 'is_telehealth_only'
            """,
            schema_name,
        )
        assert overlay_col == "is_telehealth_only"
    finally:
        await engine.dispose()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def test_migration_offline_sql_emits_existence_guarded_autocommit_ddl(monkeypatch):
    migration_mod = _load_migration_module()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setenv("DB_SCHEMA", "mrf")
    rendered_lines: list[str] = []
    ctx = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": None},
    )

    def _capture(sql_text, *_args, **_kwargs):
        rendered_lines.append(str(sql_text))

    monkeypatch.setattr(ctx.impl, "static_output", _capture)
    with Operations.context(ctx):
        migration_mod.upgrade()
    joined_ddl = "\n".join(rendered_lines)
    assert "COMMIT" in joined_ddl
    assert "SET lock_timeout = '250ms'" in joined_ddl
    assert 'ALTER TABLE IF EXISTS "mrf"."provider_directory_address_overlay"' in joined_ddl
    assert 'ALTER TABLE IF EXISTS "mrf"."entity_address_unified"' in joined_ddl
    assert 'ALTER TABLE IF EXISTS "mrf"."entity_address_unified_old"' in joined_ddl
    assert "RESET lock_timeout" in joined_ddl


_CLASSIFIER_CASES = (
    (
        "phys_vi",
        [{"system": "http://terminology.hl7.org/CodeSystem/location-physical-type", "code": "vi"}],
        None,
        "Clinic A",
        None,
        "100 Main St",
        None,
    ),
    (
        "type_vi_no_phys",
        None,
        [{"system": "http://terminology.hl7.org/CodeSystem/v3-RoleCode", "code": "VI"}],
        "Clinic B",
        None,
        "100 Main St",
        None,
    ),
    ("type_vi_with_phys", [{"code": "bu"}], [{"code": "VI"}], "Clinic C", None, "100 Main St", None),
    ("phrase_only", None, None, "This Location Offers Telehealth Services Only", None, "100 Main St", None),
    ("contradictory_not_only", [{"code": "vi"}], None, "Not telehealth only clinic", None, "100 Main St", None),
    ("contradictory_in_person", None, None, "Telehealth only and in-person visits", None, "100 Main St", None),
    ("contradictory_walk_in", None, None, "Virtual visits only (walk-in available)", None, "100 Main St", None),
    ("contradictory_onsite", None, None, "Telemedicine only with onsite lab", None, "100 Main St", None),
    ("placeholder_line", None, None, "Clinic D", None, "VIRTUAL VISITS ONLY", None),
    ("role_array_virtual", None, None, "Clinic E", None, "100 Main St", [{"supported": True, "virtual_only": True}]),
    ("role_array_legacy", None, None, "Clinic F", None, "100 Main St", [{"supported": True}]),
    ("role_object_ignored", None, None, "Clinic G", None, "100 Main St", {"virtual_only": True}),
)


@pytest.mark.asyncio
async def test_postgres_sql_classifier_matches_python_classifier():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_cls_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".loc_test (
                case_id text PRIMARY KEY, physical_type_codes jsonb, type_codes jsonb,
                name text, description text, first_line text, telehealth jsonb
            )
            """
        )
        for case_id, phys, tcodes, name_val, desc_val, fline, role_th in _CLASSIFIER_CASES:
            await conn.execute(
                f'INSERT INTO "{schema_name}".loc_test VALUES ($1, $2::jsonb, $3::jsonb, $4, $5, $6, $7::jsonb)',
                case_id,
                json.dumps(phys) if phys is not None else None,
                json.dumps(tcodes) if tcodes is not None else None,
                name_val,
                desc_val,
                fline,
                json.dumps(role_th) if role_th is not None else None,
            )
        expr_sql = location_telehealth_only_sql("loc", role_alias="loc")
        pg_rows = await conn.fetch(f'SELECT loc.case_id, ({expr_sql}) AS is_th FROM "{schema_name}".loc_test AS loc')
        pg_by_case = {rec["case_id"]: bool(rec["is_th"]) for rec in pg_rows}
        for case_id, phys, tcodes, name_val, desc_val, fline, role_th in _CLASSIFIER_CASES:
            is_expected = is_telehealth_only_location(
                physical_type_codes=phys,
                type_codes=tcodes,
                name=name_val,
                description=desc_val,
                first_line=fline,
                role_telehealth=role_th,
            )
            assert pg_by_case[case_id] is is_expected, f"mismatch for case {case_id}"
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_pre_collapse_logical_modality():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_pre_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(
            f'CREATE TABLE "{schema_name}".stage_ov '
            "(source_id integer, npi bigint, address_key uuid, phone text, is_telehealth_only boolean)"
        )
        key_mixed, key_virtual = uuid4(), uuid4()
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".stage_ov VALUES
              (1, 1000000004, $1, '5551112222', true),
              (1, 1000000004, $1, '5553334444', false),
              (1, 1000000004, $2, '5551112222', true),
              (1, 1000000004, $2, '5559998888', true)
            """,
            key_mixed,
            key_virtual,
        )
        normalized = await conn.fetch(
            f"""
            SELECT address_key,
                   BOOL_AND(COALESCE(is_telehealth_only, false)) OVER (
                       PARTITION BY source_id, npi, address_key
                   ) AS logical_th
              FROM "{schema_name}".stage_ov
            """
        )
        assert all(rec["logical_th"] is False for rec in normalized if rec["address_key"] == key_mixed)
        assert all(rec["logical_th"] is True for rec in normalized if rec["address_key"] == key_virtual)
        collapse_sql = overlay_collapse.collapse_component_select_sql(
            f'SELECT * FROM "{schema_name}".stage_ov', "source_record_id"
        )
        assert "BOOL_AND(COALESCE(deduped_raw.is_telehealth_only, false)) OVER (" in collapse_sql
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_three_valued_mailbox_aggregation():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_agg_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(
            f'CREATE TABLE "{schema_name}".stage_addr '
            "(group_name text, first_line text, second_line text, address_sources varchar[], is_telehealth_only boolean)"
        )
        blind_expr = modality_blind_telehealth_sql("first_line", "second_line")
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".stage_addr VALUES
              ('pmb_fhir_plus_nppes', '100 Main St', 'PMB 204', ARRAY['provider_directory_fhir']::varchar[], true),
              ('pmb_fhir_plus_nppes', '100 Main St', 'PMB 204', ARRAY['npi_address']::varchar[], false),
              ('attached_pmb_nppes', '100 Main St', 'Pmb94731', ARRAY['provider_directory_fhir']::varchar[], true),
              ('attached_pmb_nppes', '100 Main St', 'Pmb94731', ARRAY['npi_address']::varchar[], false),
              ('attached_pob_nppes', 'POB123', NULL, ARRAY['provider_directory_fhir']::varchar[], true),
              ('attached_pob_nppes', 'POB123', NULL, ARRAY['npi_address']::varchar[], false),
              ('boxwood_street', '100 Boxwood Rd', NULL, ARRAY['provider_directory_fhir']::varchar[], true),
              ('boxwood_street', '100 Boxwood Rd', NULL, ARRAY['npi_address']::varchar[], false),
              ('poblete_street', '200 Poblete Ave', NULL, ARRAY['provider_directory_fhir']::varchar[], true),
              ('poblete_street', '200 Poblete Ave', NULL, ARRAY['npi_address']::varchar[], false),
              ('street_fhir_plus_cms', '200 Oak St', NULL, ARRAY['provider_directory_fhir']::varchar[], true),
              ('street_fhir_plus_cms', '200 Oak St', NULL, ARRAY['cms_doctors']::varchar[], false),
              ('street_fhir_plus_nppes', '300 Pine St', NULL, ARRAY['provider_directory_fhir']::varchar[], true),
              ('street_fhir_plus_nppes', '300 Pine St', NULL, ARRAY['npi_address']::varchar[], false),
              ('nppes_only_pmb', '400 Elm St', 'PMB 10', ARRAY['npi_address']::varchar[], false)
            """
        )
        vote_expr = stage_telehealth_vote_sql("s")
        agg_rows = await conn.fetch(
            f"""
            SELECT s.group_name,
                   COALESCE(BOOL_AND({vote_expr}), false) AS final_th,
                   COUNT(*) FILTER (WHERE ({blind_expr}) IS NULL) AS blind_nulls
              FROM "{schema_name}".stage_addr AS s
             GROUP BY s.group_name
            """
        )
        agg_by_group = {rec["group_name"]: bool(rec["final_th"]) for rec in agg_rows}
        assert agg_by_group == {
            "pmb_fhir_plus_nppes": True,
            "attached_pmb_nppes": True,
            "attached_pob_nppes": True,
            "boxwood_street": False,
            "poblete_street": False,
            "street_fhir_plus_cms": False,
            "street_fhir_plus_nppes": False,
            "nppes_only_pmb": False,
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _create_stage_corroboration_fixture(conn, schema_name: str, phys_key, virt_key) -> None:
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"""
        CREATE TABLE "{schema_name}".stage_unified (
            location_key text PRIMARY KEY, entity_type text, npi bigint, inferred_npi bigint,
            type text, address_precision text, premise_key uuid, address_key uuid,
            first_line text, second_line text, postal_code text, state_name text,
            state_code text, zip5 text, lat double precision, long double precision,
            address_source_mask integer, date_added timestamp, address_sources varchar[],
            is_telehealth_only boolean NOT NULL DEFAULT false
        )
        """
    )
    await conn.execute(
        f"CREATE FUNCTION \"{schema_name}\".addr_unit_norm_v1(text, text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT ''::text $$"
    )
    await conn.execute(
        f"CREATE FUNCTION \"{schema_name}\".addr_street_norm_v1(text, text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT ''::text $$"
    )
    await conn.execute(
        f"""
        INSERT INTO "{schema_name}".stage_unified VALUES
          ('loc_phys', 'npi', 1000000004, NULL, 'practice', 'street', $1, $1, '100 Main St', NULL, '01001', 'MA', 'MA', '01001', 42.1, -72.6, 1, NULL, ARRAY['provider_directory_fhir']::varchar[], false),
          ('loc_virt', 'npi', 1000000004, NULL, 'practice', 'street', $2, $2, '100 Main St', 'Ste 200', '01001', 'MA', 'MA', '01001', 42.1, -72.6, 1, NULL, ARRAY['provider_directory_fhir']::varchar[], true)
        """,
        phys_key,
        virt_key,
    )


@pytest.mark.asyncio
async def test_postgres_stage_corroboration_marks_telehealth_as_mail_and_zero():
    """Corroboration treats telehealth-only stage rows as non-physical mail with zero physical score."""
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_cor_{uuid4().hex[:10]}"
    try:
        await _create_stage_corroboration_fixture(conn, schema_name, uuid4(), uuid4())
        stage_cte = corroboration_v8_sql.stage_rows_cte_sql(
            schema_name,
            "stage_unified",
            "TRUE",
            ("", "computed.building_key"),
            has_entity_subtype_column=False,
            has_second_line_column=True,
            has_telehealth_only_column=True,
        )
        keyed_rows = await conn.fetch(f"{stage_cte.rstrip(',')} SELECT location_key, is_mail FROM stage_rows_raw")
        assert {rec["location_key"]: bool(rec["is_mail"]) for rec in keyed_rows} == {
            "loc_phys": False,
            "loc_virt": True,
        }
        export_sql = corroboration_scoring.copy_stage_export_sql(
            schema_name, "stage_unified", has_telehealth_only_column=True
        )
        assert {rec["location_key"]: rec["type"] for rec in await conn.fetch(export_sql)} == {
            "loc_phys": "practice",
            "loc_virt": "mail",
        }
        scored_virtual = corroboration_scoring.score_address_corroboration(
            fhir_parent_n_locs={"PAYER_A": 1},
            options=corroboration_scoring.CorroborationScoreOptions(address_type="mail"),
        )
        assert (
            scored_virtual.global_logit,
            scored_virtual.score,
            scored_virtual.tier,
            scored_virtual.distinct_payer_count,
        ) == (-15.0, 0, 1, 0)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_fhir_overlay_export_excludes_telehealth_votes():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_fex_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        phys_key, virt_key = uuid4(), uuid4()
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".provider_directory_address_overlay (
                npi bigint, first_line text, second_line text, postal_code text,
                premise_key uuid, address_key uuid, source_id text,
                is_telehealth_only boolean NOT NULL DEFAULT false
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".provider_directory_address_overlay VALUES
              (1000000004, '100 Main St', NULL, '01001', $1, $1, 'src_phys', false),
              (1000000004, '100 Main St', 'PMB 55', '01001', $2, $2, 'src_virt', true)
            """,
            phys_key,
            virt_key,
        )
        fhir_rows = await conn.fetch(
            corroboration_scoring.fhir_overlay_export_sql(
                schema_name,
                corroboration_scoring.FhirOverlayExportConfig(
                    has_dataset_table=False, has_source_table=False, has_overlay_telehealth_only=True
                ),
            )
        )
        assert [rec["source_id"] for rec in fhir_rows] == ["src_phys"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_provider_geo_search_excludes_telehealth():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_geo_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        phys_key, virt_key = uuid4(), uuid4()
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".entity_address_unified (
                npi bigint, address_key uuid, location_key text, entity_type text,
                lat double precision, long double precision, state_name text, state_code text,
                type text, address_precision text, taxonomy_array text[], zip5 text,
                postal_code text, confidence_score smallint, source_count integer,
                row_origin text, is_telehealth_only boolean NOT NULL DEFAULT false
            )
            """
        )
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".geo_load (
                npi bigint, address_key uuid, location_key text, entity_type text,
                lat double precision, long double precision, state_name text, state_code text,
                type text, address_precision text, taxonomy_array text[], zip5 text,
                postal_code text, confidence_score smallint, source_count integer,
                premise_key uuid, first_line text, second_line text, formatted_address text,
                distinct_payer_count integer, distinct_fhir_payer_count integer,
                source_record_ids integer, is_pmb boolean, inferred_npi boolean
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".entity_address_unified VALUES
              (1000000004, $1, 'loc_phys', 'npi', 42.1, -72.6, 'MA', 'MA', 'practice', 'street', ARRAY['207Q00000X'], '01001', '01001', 80, 2, 'base', false),
              (1000000004, $2, 'loc_virt', 'npi', 42.1, -72.6, 'MA', 'MA', 'practice', 'street', ARRAY['207Q00000X'], '01001', '01001', 0, 1, 'base', true)
            """,
            phys_key,
            virt_key,
        )
        copy_sql = provider_geo_search._addresses_copy_plan_sql(
            schema_name,
            f'"{schema_name}".geo_load',
            uses_service_locations=True,
            has_entity_type=True,
            has_row_origin=True,
            has_telehealth_only=True,
            available_office_cols=frozenset(),
        ).format(block_range="TRUE")
        await conn.execute(copy_sql)
        geo_locs = [
            rec["location_key"] for rec in await conn.fetch(f'SELECT location_key FROM "{schema_name}".geo_load')
        ]
        assert geo_locs == ["loc_phys"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_network_geo_office_excludes_telehealth():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_ngo_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        phys_key, virt_key = uuid4(), uuid4()
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".staged_net_geo (
                location_key text, npi bigint, _office_premise_key uuid, address_key uuid,
                lat double precision, long double precision, type text, address_precision text,
                max_network_score smallint, source_count integer,
                is_telehealth_only boolean NOT NULL DEFAULT false
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".staged_net_geo VALUES
              ('loc_phys', 1000000004, $1, $1, 42.1, -72.6, 'practice', 'street', 80, 2, false),
              ('loc_virt', 1000000004, $2, $2, 42.1, -72.6, 'practice', 'street', 80, 1, true)
            """,
            phys_key,
            virt_key,
        )
        _prefix, visible_cte = network_geo_search_office._visible_serving_cte_sql(
            f'"{schema_name}".staged_net_geo',
            loo_scores_table=None,
            loo_plan=None,
            layout=None,
            has_carried_loo=False,
            has_staged_confidence=False,
            has_staged_telehealth_only=True,
        )
        office_locs = [
            rec["location_key"]
            for rec in await conn.fetch(f"WITH {visible_cte} SELECT location_key FROM visible_serving")
        ]
        assert office_locs == ["loc_phys"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_enforce_virtual_only_stage_scores_zeroes_non_npi(monkeypatch):
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_vs_{uuid4().hex[:10]}"

    async def _run_status(statement: str) -> str:
        return await conn.execute(statement)

    monkeypatch.setattr(corroboration_phase.preparation_admission, "tuned_status", _run_status)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        await conn.execute(
            f"""
            CREATE TABLE "{schema_name}".stage_scores (
                location_key text PRIMARY KEY, entity_type text,
                is_telehealth_only boolean NOT NULL DEFAULT false,
                global_logit double precision, confidence_score smallint, confidence_tier smallint,
                distinct_payer_count integer, distinct_fhir_payer_count integer,
                distinct_mrf_only_payer_count integer, fhir_payer_credit numeric,
                mrf_only_payer_credit numeric, min_payer_npi_location_count integer
            )
            """
        )
        await conn.execute(
            f"""
            INSERT INTO "{schema_name}".stage_scores VALUES
              ('org_virt', 'organization', true, 2.5, 65, 3, 2, 2, 0, 1.5, 0, 1),
              ('org_phys', 'organization', false, 2.5, 65, 3, 2, 2, 0, 1.5, 0, 1)
            """
        )
        await corroboration_phase._enforce_virtual_only_stage_scores(
            SimpleNamespace(db_schema=f'"{schema_name}"', stage_table="stage_scores"),
            SimpleNamespace(has_stage_telehealth_only_col=True, has_global_logit_col=True, has_payer_logits_col=False),
        )
        scores_by_key = {
            rec["location_key"]: dict(rec)
            for rec in await conn.fetch(
                f"SELECT location_key, global_logit, confidence_score, confidence_tier, distinct_payer_count "
                f'FROM "{schema_name}".stage_scores'
            )
        }
        assert scores_by_key["org_virt"] == {
            "location_key": "org_virt",
            "global_logit": -15.0,
            "confidence_score": 0,
            "confidence_tier": 1,
            "distinct_payer_count": 0,
        }
        assert scores_by_key["org_phys"]["confidence_score"] == 65
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _create_partial_refresh_fixture(conn, schema_name: str, addr_key) -> None:
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"""
        CREATE TABLE "{schema_name}".provider_directory_location (
            source_id text, resource_id text, physical_type_codes jsonb, type_codes jsonb,
            name text, description text, first_line text
        )
        """
    )
    await conn.execute(
        f'CREATE TABLE "{schema_name}".provider_directory_practitioner_role (source_id text, resource_id text, telehealth jsonb)'
    )
    await conn.execute(
        f"""
        CREATE TABLE "{schema_name}".stage_ov (
            source_record_id text PRIMARY KEY, source_id text, resource_type text, resource_id text,
            npi bigint, address_key uuid, first_line text, member_record_ids varchar[],
            is_telehealth_only boolean NOT NULL DEFAULT false
        )
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{schema_name}".provider_directory_location VALUES
          ('src1', 'loc1', '[{{"code": "vi"}}]'::jsonb, NULL, 'Virtual Clinic', NULL, '100 Main St'),
          ('src1', 'l', '[{{"code": "vi"}}]'::jsonb, NULL, 'Colon Virtual Clinic', NULL, '200 Main St')
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{schema_name}".provider_directory_practitioner_role VALUES
          ('src1', 'role1', NULL),
          ('src1', 'r:1', '[{{"virtual_only": true}}]'::jsonb)
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{schema_name}".stage_ov VALUES
          ('provider_directory_fhir:practitioner_role:src1:role1:loc1', 'src1', 'PractitionerRole', 'role1', 1000000004, $1, '100 Main St', NULL, true),
          ('provider_directory_fhir:practitioner:src1:prac1:0', 'src1', 'Practitioner', 'prac1', 1000000004, $1, '100 Main St', NULL, false),
          ('provider_directory_fhir:practitioner_role:src1:r:1:l', 'src1', 'PractitionerRole', 'r:1', 1000000005, $2, '200 Main St', NULL, true),
          ('provider_directory_fhir:practitioner:src1:prac2:0', 'src1', 'Practitioner', 'prac2', 1000000005, $2, '200 Main St', NULL, false)
        """,
        addr_key,
        uuid4(),
    )


@pytest.mark.asyncio
async def test_postgres_partial_overlay_refresh_restores_retained_virtual_modality():
    conn = await _connect_or_skip()
    schema_name = f"tmp_th_pr_{uuid4().hex[:10]}"

    async def _exec_status(statement: str, **params) -> str:
        rendered = statement
        if "scoped_sources" in params:
            rendered = rendered.replace("CAST(:scoped_sources AS varchar[])", "ARRAY['src1']::varchar[]")
        return await conn.execute(rendered)

    fake_fhir = SimpleNamespace(
        db=SimpleNamespace(status=_exec_status),
        _qt=lambda sch, tbl: f'"{sch}"."{tbl}"',
        _coerce_rowcount=lambda res: int(str(res).split()[-1]),
        _provider_directory_address_overlay_columns=lambda: (
            "source_record_id",
            "member_record_ids",
            "is_telehealth_only",
        ),
    )
    restore_sql = overlay_batch._restore_retained_component_sql(
        fake_fhir,
        schema_name,
        f'"{schema_name}".stage_ov',
        resource_type="PractitionerRole",
        has_scoped_sources=True,
        has_member_ids=True,
    )
    assert set(text(restore_sql).compile().params) == {"scoped_sources"}
    try:
        await _create_partial_refresh_fixture(conn, schema_name, uuid4())
        await overlay_batch._normalize_stage_telehealth_modality(fake_fhir, f'"{schema_name}".stage_ov')
        flattened = await conn.fetchval(
            f"SELECT is_telehealth_only FROM \"{schema_name}\".stage_ov WHERE resource_type = 'PractitionerRole'"
        )
        assert flattened is False

        # Partial refresh removes physical Practitioner component; retained PractitionerRole must recover true.
        await conn.execute(f"DELETE FROM \"{schema_name}\".stage_ov WHERE resource_type = 'Practitioner'")
        await overlay_batch._restore_retained_component_telehealth_modality(
            fake_fhir,
            schema_name,
            f'"{schema_name}".stage_ov',
            scoped_sources=["src1"],
            refresh_types=["Practitioner"],
        )
        await overlay_batch._normalize_stage_telehealth_modality(fake_fhir, f'"{schema_name}".stage_ov')
        recovered_rows = await conn.fetch(
            f'SELECT resource_id, is_telehealth_only FROM "{schema_name}".stage_ov '
            "WHERE resource_type = 'PractitionerRole' ORDER BY resource_id"
        )
        assert {row["resource_id"]: row["is_telehealth_only"] for row in recovered_rows} == {
            "r:1": True,
            "role1": True,
        }
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_postgres_not_only_telehealth_phrases_are_excluded():
    """Verify PostgreSQL SQL classifier rejects 'not only telehealth' while keeping true telehealth-only."""
    conn = await _connect_or_skip()
    try:
        expr = location_telehealth_only_sql("loc")
        rows = await conn.fetch(
            f"""
            WITH loc(physical_type_codes, type_codes, name, description, first_line) AS (
                VALUES
                    (NULL::jsonb, NULL::jsonb, 'Clinic A', 'We offer not only telehealth but also office visits.', '100 Main St'),
                    (NULL::jsonb, NULL::jsonb, 'Clinic B', 'Not only offers virtual care for patients.', '100 Main St'),
                    (NULL::jsonb, NULL::jsonb, 'Clinic C', 'We offer only telehealth', '100 Main St'),
                    (NULL::jsonb, NULL::jsonb, 'Clinic D', 'Telehealth only - we treat not only adults but also children.', '100 Main St')
            )
            SELECT loc.name, ({expr}) AS flag FROM loc ORDER BY loc.name
            """
        )
        assert {row["name"]: row["flag"] for row in rows} == {
            "Clinic A": False,
            "Clinic B": False,
            "Clinic C": True,
            "Clinic D": True,
        }
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_configured_postgres_connect_failure_has_no_chained_dsn_exception(monkeypatch):
    monkeypatch.setenv("NETWORK_REGISTRY_TEST_DSN", "postgresql://test_reader@private.host.invalid:5432/db")

    async def _boom(_dsn: str):
        raise OSError("could not resolve private.host.invalid for test_reader")

    monkeypatch.setattr(asyncpg, "connect", _boom)
    with pytest.raises(pytest.fail.Exception) as caught:
        await _connect_or_skip()
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None
    assert "OSError" in str(caught.value)
    assert "test_reader" not in str(caught.value)
    assert "private.host.invalid" not in str(caught.value)

    monkeypatch.setenv("NETWORK_REGISTRY_TEST_DSN", "not-a-valid-dsn://private.host.invalid/db")
    with pytest.raises(pytest.fail.Exception) as invalid_dsn:
        _create_sanitized_async_engine()
    assert invalid_dsn.value.__cause__ is None
    assert invalid_dsn.value.__context__ is None
    assert "private.host.invalid" not in str(invalid_dsn.value)
